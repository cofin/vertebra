---
type: Task
id: "ch10-tests-data:t28"
chapter_id: ch10-tests-data
title: "Collect db source scanners into one file"
description: "Move every db test that reads source, AST, or repository files into tests/unit/db/test_import_boundaries.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t01"
  - "ch10-tests-data:t13"
  - "ch10-tests-data:t17"
  - "ch10-tests-data:t18"
read_set:
  - src/py/tests/unit/db/test_import_boundaries.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_import_boundaries.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
tests:
  - src/py/tests/unit/db/test_import_boundaries.py
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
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
last_verified_commit: ce5c66ff
last_reviewed_commit: bc69d87d
verification_evidence: "DB source scanners collected into db/test_import_boundaries.py; 49 + 216 + 3425 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: ce5c66ff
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
  - import-boundaries
---

# Collect db source scanners into one file

## Objective & Scope Boundary

Gather all db source scanners in one file so PA-26 touches one file and later moves skip scanners. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_import_boundaries.py`
- `src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py`
- `src/py/tests/unit/db/test_dbapi_standalone.py`
- `src/py/tests/unit/db/test_duckdb_driver.py`
- `src/py/tests/unit/db/test_postgres_native_adapters.py`
- `src/py/tests/unit/db/test_oracle_adapter.py`
- `src/py/tests/unit/db/test_postgres_native_arrow_streams.py`
- `src/py/tests/unit/db/test_db_unified_driver_contracts.py`
- `src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py`
- `src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Kept gates move here: `test_vertebra_db_ast_upward_import_boundary_gate`, `test_generic_db_engine_purity` with `test_engine_purity_rejects_adapter_execution`, `test_engine_purity_accepts_annotations_metadata_and_polymorphic_loading`, `test_engine_purity_rejects_engine_sql_construction`, `test_engine_purity_rejects_relative_adapter_import`, `test_capability_exports_on_driver_and_lazy_db_root_with_zero_upward_imports`, `test_dbapi_source_has_no_forbidden_imports`, and `test_arrow_count_keeps_arrow_module_engine_agnostic`.
- These boundary gates are kept too, because nothing else enforces them. `review_setup.py` checks `to_thread` only under `vertebra/storage/`, and no lint rule covers Cargo features or Rust source:
  - `test_async_driver_has_zero_thread_offload` (Postgres async driver has no `to_thread`).
  - `test_cargo_manifests_exclude_unconditional_gcp_and_tonic_dependencies` (wheel isolation: `vertebra-py` has no `google-cloud-*` or `tonic`, `vertebra-db` default features are empty).
  - `test_cursor_out_bind_no_dbapi_import_in_crate` (the Oracle crate holds no `dbapi` reference).
  - The import half of `test_duckdb_adapter_modules_contain_zero_thread_offload_or_legacy_imports`, renamed `test_duckdb_adapter_modules_have_no_thread_offload_or_legacy_imports`: the `ast` asserts on `sqlite3`, PyPI `duckdb`, and `to_thread`.
- The other half of the DuckDB test is deleted here under R7: the `issubclass(SyncDuckDBDriver, SyncDatabaseDriver)`, `issubclass(AsyncDuckDBDriver, AsyncDatabaseDriver)`, and `not issubclass(AsyncDuckDBDriver, ThreadOffloadAsyncDatabaseDriver)` structure pins, and the `GIL_USED` pin that `unit/test_freethreaded_gil.py::test_native_modules_declare_gil_used_false` already covers for `vertebra._duckdb`. Drop imports that become unused.
- PA-26 candidates move here: `test_zero_type_ignore_override_annotations_in_db_drivers` and `test_vertebra_drivers_directory_removed`.
- Group the file into two sections: kept gates first, PA-26 candidates second, each candidate with a one-line docstring naming its pattern.
- `test_conformance_gate.py` stays on the keep list and keeps its scanner.
- Subprocess lazy-import tests are behavior tests and stay where they are.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Scanners collected | `git grep -l 'ast.parse\|inspect.getsource\|rglob(' src/py/tests/unit/db` | Only `test_import_boundaries.py` and `test_conformance_gate.py`. |
| Gates pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_import_boundaries.py src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py src/py/tests/unit/db/test_dbapi_standalone.py -q --tb=short -n auto
```

## Acceptance Criteria

- Every db source scanner lives in `test_import_boundaries.py` or the kept conformance gate.
- The PA-26 candidate section holds only the two tests named above; the thread-offload, Cargo-dependency, and crate-`dbapi` gates sit in the kept section.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
