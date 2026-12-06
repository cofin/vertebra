---
type: Task
id: "ch01-databricks:t34"
chapter_id: ch01-databricks
title: "Wire wheel, free-threading, conformance, and live tests"
description: "Register databricks in test_optional_driver_wheels.py, test_freethreaded_gil.py, and test_driver_conformance.py, and add opt-in live warehouse and cluster tests."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch01-databricks:t22"
  - "ch01-databricks:t32"
  - "ch01-databricks:t33"
read_set:
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:212-236"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:238-242"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:312-320"
  - "src/py/tests/unit/test_freethreaded_gil.py:18-32"
  - "src/py/tests/unit/test_freethreaded_gil.py:79-115"
  - "src/py/tests/integration/db/test_driver_conformance.py:508-540"
  - "src/py/tests/integration/db/test_driver_conformance.py:742-747"
files: []
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/unit/test_freethreaded_gil.py
  - src/py/tests/integration/db/test_driver_conformance.py
  - src/py/tests/integration/db/test_databricks_live.py
estimated_loc: 160
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Optional wheel isolation and stub exclusion tests"
  - id: gil-tests
    resource: src/py/tests/unit/test_freethreaded_gil.py
    title: "GIL-exempt modules and immutable pyclass lists"
  - id: conformance-tests
    resource: src/py/tests/integration/db/test_driver_conformance.py
    title: "Declarative EngineConformanceSpec registry"
tags:
  - databricks
  - testing
  - conformance
---

# Wire wheel, free-threading, conformance, and live tests

## Objective & Scope Boundary

Register Databricks in the shared wheel [^wheel-tests], free-threading [^gil-tests], and conformance [^conformance-tests] tests, and add opt-in live tests (`REQ-01`, `REQ-02`, `REQ-05`, `REQ-15`).

`src/py/tests/conftest.py` stays unchanged (no Databricks container). `src/py/tests/unit/build/packaging/test_extension_wheels.py`, `SIBLING_WHEEL_MANIFESTS`, and `sibling_stubs` change in `t33`.

## Bounded Read Manifest

- `src/py/tests/unit/db/test_optional_driver_wheels.py:212-236` — Runtime surface tests [^wheel-tests].
- `src/py/tests/unit/db/test_optional_driver_wheels.py:238-242`, `312-320` — `package` parametrize lists against `tools/scripts/verify_wheels.py`.
- `src/py/tests/unit/test_freethreaded_gil.py:18-32` — `_GIL_EXEMPT_MODULES` [^gil-tests].
- `src/py/tests/unit/test_freethreaded_gil.py:79-115` — `_IMMUTABLE_PYCLASSES`.
- `src/py/tests/integration/db/test_driver_conformance.py:508-540` — `bigquery` `EngineConformanceSpec` [^conformance-tests].
- `src/py/tests/integration/db/test_driver_conformance.py:742-747` — Env-DSN skip pattern.

## Contracts & Edge Cases

- `test_optional_driver_wheels.py`:
  - Add `"databricks"` to both `package` parametrize lists exercising `tools/scripts/verify_wheels.py::COMPANION_SPECS["databricks"]`.
  - Add `test_databricks_drivers_raise_missing_dependency_error_when_wheel_absent` (both drivers, `vertebra-core[databricks]`).
  - Add `test_vertebra_databricks_runtime_module_surface` (`GIL_USED is False`, four classes).
- `test_freethreaded_gil.py`: add `"vertebra._databricks"` to `_GIL_EXEMPT_MODULES`, and `*(("vertebra._databricks", c) for c in ("SyncDatabricksClient", "AsyncDatabricksClient", "SyncDatabricksCursor", "AsyncDatabricksCursor"))` to `_IMMUTABLE_PYCLASSES` (matching the `#[pyclass(frozen, immutable_type, module = "vertebra._databricks")]` declarations from `t18`..`t21`).
- `test_driver_conformance.py`: add `EngineConformanceSpec(engine="databricks", config_cls=DatabricksConfig, sync_driver_cls=SyncDatabricksDriver, async_driver_cls=AsyncDatabricksDriver, sample_url="databricks://example.cloud.databricks.com/main/default?http_path=/sql/1.0/endpoints/abc123", placeholder_style="qmark", items_ddl=_DATABRICKS_ITEMS_DDL, types_ddl=_DATABRICKS_TYPES_DDL, constraint_error_types=(IntegrityError, DatabaseError), invalid_sql_error_types=(ProgrammingError, OperationalError), native_extension_module="vertebra._databricks", env_dsn_vars=("VERTEBRA_CONFORMANCE_DATABRICKS_DSN",))`, skipping with `"Databricks conformance requires VERTEBRA_CONFORMANCE_DATABRICKS_DSN"` when unset.
- `test_databricks_live.py`: skips unless `VERTEBRA_CONFORMANCE_DATABRICKS_DSN` is set. Covers `SELECT 1`, `select_to_arrow` non-empty and `WHERE 1 = 0`, an async cursor round trip, and `cancel()`. With `VERTEBRA_CONFORMANCE_DATABRICKS_CLUSTER_DSN` set, it also runs a parameterized Thrift query, which checks the `t13`/`t14` field ids against a real cluster.
- Google-style docstrings and no inline `#` comments.

## Test Matrix

| Test id | Expected Result |
| --- | --- |
| `src/py/tests/unit/test_freethreaded_gil.py::test_native_modules_declare_gil_used_false[vertebra._databricks]` | Passes |
| `src/py/tests/unit/test_freethreaded_gil.py::test_native_pyclasses_enforce_immutable_type[vertebra._databricks-SyncDatabricksClient]` | Passes |
| `...::test_native_pyclasses_enforce_immutable_type[vertebra._databricks-AsyncDatabricksClient]` | Passes |
| `...::test_native_pyclasses_enforce_immutable_type[vertebra._databricks-SyncDatabricksCursor]` | Passes |
| `...::test_native_pyclasses_enforce_immutable_type[vertebra._databricks-AsyncDatabricksCursor]` | Passes |
| `test_optional_driver_wheels.py -k databricks` | Passes |
| `test_driver_conformance.py -k databricks` and `test_databricks_live.py` without env vars | Metadata checks pass; live tests skip |

## Verification

```bash
uv run --no-sync pytest "src/py/tests/unit/test_freethreaded_gil.py::test_native_modules_declare_gil_used_false[vertebra._databricks]" "src/py/tests/unit/test_freethreaded_gil.py::test_native_pyclasses_enforce_immutable_type[vertebra._databricks-SyncDatabricksClient]" "src/py/tests/unit/test_freethreaded_gil.py::test_native_pyclasses_enforce_immutable_type[vertebra._databricks-AsyncDatabricksClient]" "src/py/tests/unit/test_freethreaded_gil.py::test_native_pyclasses_enforce_immutable_type[vertebra._databricks-SyncDatabricksCursor]" "src/py/tests/unit/test_freethreaded_gil.py::test_native_pyclasses_enforce_immutable_type[vertebra._databricks-AsyncDatabricksCursor]" -q --tb=short
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -k databricks -q --tb=short
uv run --no-sync pytest src/py/tests/integration/db/test_driver_conformance.py src/py/tests/integration/db/test_databricks_live.py -k databricks -q --tb=short
```

`make databricks-wheel-check` runs at `/flow:finish`.

## Acceptance Criteria

- The five free-threading test ids pass.
- Wheel isolation tests cover all 13 companions.
- Conformance and live modules skip cleanly without env DSNs.

[^wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Optional wheel isolation tests.
[^gil-tests]: `src/py/tests/unit/test_freethreaded_gil.py` — Free-threading module and class lists.
[^conformance-tests]: `src/py/tests/integration/db/test_driver_conformance.py` — Database conformance specs.
