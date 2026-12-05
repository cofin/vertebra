---
type: Task
id: "ch01-databricks:t25"
chapter_id: ch01-databricks
title: "Wire wheel isolation, conformance spec, and opt-in live tests"
description: "Register databricks in test_optional_driver_wheels.py and test_driver_conformance.py, add opt-in live warehouse tests, and run databricks-wheel-check."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch01-databricks:t20"
  - "ch01-databricks:t21"
  - "ch01-databricks:t22"
  - "ch01-databricks:t23"
  - "ch01-databricks:t24"
read_set:
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:47-61"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:194-211"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:238-242"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:312-320"
  - "src/py/tests/integration/db/test_driver_conformance.py:508-540"
  - "src/py/tests/integration/db/test_driver_conformance.py:742-747"
  - "src/py/tests/unit/build/test_packaging_and_pgo.py:655-714"
  - "src/py/tests/unit/test_freethreaded_gil.py:18-32"
files:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/integration/db/test_driver_conformance.py
  - src/py/tests/integration/db/test_databricks_live.py
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/unit/build/test_packaging_and_pgo.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/integration/db/test_driver_conformance.py
  - src/py/tests/integration/db/test_databricks_live.py
estimated_loc: 145
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Optional wheel isolation and stub exclusion unit tests"
  - id: conformance-tests
    resource: src/py/tests/integration/db/test_driver_conformance.py
    title: "Declarative EngineConformanceSpec registry"
tags:
  - databricks
  - testing
  - conformance
  - packaging
---

# Wire wheel isolation, conformance spec, and opt-in live tests

## Objective & Scope Boundary

Add `vertebra-databricks` to `test_optional_driver_wheels.py`, register the `databricks` `EngineConformanceSpec` in `test_driver_conformance.py`, add opt-in live warehouse tests in `test_databricks_live.py`, and run `make databricks-test` and `make databricks-wheel-check` (`REQ-01`, `REQ-05`, `REQ-15`).

Do not edit `src/py/tests/conftest.py` (no Docker container exists for Databricks).

## Bounded Read Manifest

- `src/py/tests/unit/db/test_optional_driver_wheels.py:47-61` — `SIBLING_WHEEL_MANIFESTS` tuple.
- `src/py/tests/unit/db/test_optional_driver_wheels.py:194-211` — `sibling_stubs` set.
- `src/py/tests/unit/db/test_optional_driver_wheels.py:238-242` and `312-320` — `verify_storage_wheel` parametrize lists.
- `src/py/tests/integration/db/test_driver_conformance.py:508-540` — `bigquery` `EngineConformanceSpec` pattern.
- `src/py/tests/integration/db/test_driver_conformance.py:742-747` — Env-DSN skip resolution pattern.

## Contracts & Edge Cases

- `src/py/tests/unit/db/test_optional_driver_wheels.py`:
  - Add `("vertebra-databricks", "src/rs/vertebra-databricks/pyproject.toml", "_databricks.pyi")` to `SIBLING_WHEEL_MANIFESTS`.
  - Add `"_databricks.pyi"` to `sibling_stubs`.
  - Add `"databricks"` to both `@pytest.mark.parametrize("package", ...)` lists (`test_companion_wheel_and_sdist_isolation_verifier` and `test_companion_isolation_runtime_and_makefile_targets`).
  - Add `test_databricks_drivers_raise_missing_dependency_error_when_wheel_absent` checking both `SyncDatabricksDriver` and `AsyncDatabricksDriver` (`vertebra-core[databricks]`).
  - Add `test_vertebra_databricks_runtime_module_surface` verifying `GIL_USED is False` and all four exported client/cursor classes.
- `src/py/tests/unit/build/test_packaging_and_pgo.py`:
  - Add `("databricks", "vertebra._databricks")` alphabetically in `test_optional_extension_pyproject_isolation_and_bundler_extra`.
  - Insert `"databricks"` alphabetically between `"bundler"` and `"duckdb"` in `other_stubs`.
- `src/py/tests/unit/test_freethreaded_gil.py`:
  - Add `"vertebra._databricks"` to `_GIL_EXEMPT_MODULES` and add `SyncDatabricksClient`, `AsyncDatabricksClient`, `SyncDatabricksCursor`, and `AsyncDatabricksCursor` to `_IMMUTABLE_PYCLASSES`.
- `src/py/tests/integration/db/test_driver_conformance.py`:
  - Add `EngineConformanceSpec(engine="databricks", config_cls=DatabricksConfig, sync_driver_cls=SyncDatabricksDriver, async_driver_cls=AsyncDatabricksDriver, sample_url="databricks://example.cloud.databricks.com/main/default?http_path=/sql/1.0/endpoints/abc123", placeholder_style="qmark", items_ddl=_DATABRICKS_ITEMS_DDL, types_ddl=_DATABRICKS_TYPES_DDL, constraint_error_types=(IntegrityError, DatabaseError), invalid_sql_error_types=(ProgrammingError, OperationalError), native_extension_module="vertebra._databricks", env_dsn_vars=("VERTEBRA_CONFORMANCE_DATABRICKS_DSN",))`.
  - In config resolution, skip with `"Databricks conformance requires VERTEBRA_CONFORMANCE_DATABRICKS_DSN"` when unset.
- `src/py/tests/integration/db/test_databricks_live.py`:
  - Module-level skip unless `VERTEBRA_CONFORMANCE_DATABRICKS_DSN` is set (and optional `VERTEBRA_CONFORMANCE_DATABRICKS_CLUSTER_DSN` for Thrift cluster-path live check).
  - Covers `SELECT 1`, `select_to_arrow` non-empty and zero-row (`WHERE 1 = 0`), async cursor round-trip, and `cancel()`.
- Zero inline `#` comments in Python code; use Google-style docstrings.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `make databricks-test` | Rust REST/Thrift loopback tests, `stubtest`, and Python unit + wheel isolation suites pass |
| `make databricks-wheel-check` | Builds isolated `vertebra-core` + `vertebra-databricks` wheels and sdist and verifies pre/post-install probes |
| `test_driver_conformance.py -k databricks` | URL parsing, metadata checks pass; live tests skip cleanly when env DSN is unset |
| `test_databricks_live.py` without env var | Skips cleanly with zero failures |

## Verification

Run the scoped Databricks suite, wheel/sdist isolation check, and conformance metadata tests.

```bash
make databricks-test
make databricks-wheel-check
uv run --no-sync pytest src/py/tests/unit/build/test_packaging_and_pgo.py src/py/tests/unit/test_freethreaded_gil.py -k "optional_extension_pyproject or databricks or gil" -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db/test_driver_conformance.py src/py/tests/integration/db/test_databricks_live.py -k "databricks" -q --tb=short
```

## Acceptance Criteria

- All 13 companion wheel manifests pass cross-sibling stub exclusion assertions.
- `make databricks-wheel-check` verifies clean core wheel exclusion, companion wheel + sdist layout, and isolated-venv `MissingDependencyError` contract.
- Conformance spec and opt-in live test module execute without errors when `VERTEBRA_CONFORMANCE_DATABRICKS_DSN` is unset.

[^wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Optional wheel isolation tests.
[^conformance-tests]: `src/py/tests/integration/db/test_driver_conformance.py` — Database conformance specs.
