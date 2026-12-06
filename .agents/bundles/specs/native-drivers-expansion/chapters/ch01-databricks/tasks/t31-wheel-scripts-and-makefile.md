---
type: Task
id: "ch01-databricks:t31"
chapter_id: ch01-databricks
title: "Wire wheel scripts and Makefile targets"
description: "Register databricks in build_ci_wheels.py and verify_storage_wheel.py and add databricks-test, databricks-wheel-check, dev, build, and stubtest Makefile wiring."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t30"
read_set:
  - "tools/scripts/build_ci_wheels.py:50-80"
  - "tools/scripts/verify_storage_wheel.py:22-98"
  - "Makefile:163-203"
  - "Makefile:244-265"
  - "Makefile:415-425"
  - "Makefile:449-510"
  - "src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest"
files:
  - tools/scripts/build_ci_wheels.py
  - tools/scripts/verify_storage_wheel.py
  - Makefile
  - src/py/tests/unit/test_bench_infrastructure.py
tests:
  - "src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest"
estimated_loc: 95
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel and sdist build list"
  - id: storage-verify
    resource: tools/scripts/verify_storage_wheel.py
    title: "Companion wheel, sdist, and isolated venv verifier"
  - id: makefile
    resource: Makefile
    title: "Build, stubtest, and wheel-check targets"
  - id: bench-infra-tests
    resource: src/py/tests/unit/test_bench_infrastructure.py
    title: "Makefile lint expected_exts and db-conformance usage assertions"
tags:
  - databricks
  - packaging
  - makefile
---

# Wire wheel scripts and Makefile targets

## Objective & Scope Boundary

Add `databricks` to `tools/scripts/build_ci_wheels.py`, `tools/scripts/verify_storage_wheel.py`, and `Makefile` (`REQ-01`, `REQ-05`).

Workflows and other test files are out of scope.

## Bounded Read Manifest

- `tools/scripts/build_ci_wheels.py:50-80` — `COMPANION_PACKAGES`, `SDIST_VERIFIED_PACKAGES`.
- `tools/scripts/verify_storage_wheel.py:22-98` — `CompanionPackage` and the `bigquery` spec.
- `Makefile:163-203` — `dev` and `build`.
- `Makefile:244-265` — `py-test`, `stubtest`, `dev-ext`.
- `Makefile:415-425` — `bigquery-wheel-check`.
- `Makefile:449-510` — `lint` and `lint-all` stubtest lists.
- `src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest` — `expected_exts` [^bench-infra-tests].

## Contracts & Edge Cases

- `build_ci_wheels.py`: add `"databricks"` to `COMPANION_PACKAGES` and `SDIST_VERIFIED_PACKAGES`.
- `verify_storage_wheel.py`:
  - `CompanionPackage = Literal["storage", "bigquery", "databricks", "spanner", "bundler"]`.
  - `COMPANION_SPECS["databricks"]`: `crate_dir="src/rs/vertebra-databricks"`, `module_name="vertebra._databricks"`, `stub_entry="vertebra/_databricks.pyi"`, `binary_prefix="vertebra/_databricks"`, `core_sentinel="vertebra/db/adapters/databricks/driver.py"`, `install_target="vertebra-core[databricks]"`, `exports=("SyncDatabricksClient", "AsyncDatabricksClient", "SyncDatabricksCursor", "AsyncDatabricksCursor", "FREE_THREADED", "GIL_USED")`, `leaked_core_attr="SyncDatabricksClient"`.
  - `preinstall_probe` asserts `MissingDependencyError` with `install_package == "vertebra-core[databricks]"`; `postinstall_probe` asserts both clients exist and `GIL_USED is False`.
- `Makefile`:
  - `--exclude vertebra-databricks` on the `dev` and `build` workspace `cargo build` lines, plus `maturin develop` lines for the crate.
  - `vertebra._databricks` in every `mypy.stubtest` and `find_spec` list (`py-test`, `stubtest`, `lint`, `lint-all`).
  - `databricks` in `dev-ext` help and error text.
  - `databricks-test`: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --quiet`, `mypy.stubtest vertebra._databricks`, and `uv run --no-sync pytest src/py/tests/unit/db/test_databricks*.py -q --tb=short`.
  - `databricks-wheel-check`: `PYTHONPATH="src/py:." uv run --no-sync python tools/scripts/verify_storage_wheel.py --package databricks`.
  - No `db-conformance` engine (Databricks has no container).
- `test_bench_infrastructure.py`: add `"vertebra._databricks"` to `expected_exts` in `test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest`.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `make -n databricks-test` and `make -n databricks-wheel-check` | Exit `0` |
| `ruff check` and `mypy` on edited scripts | Exit `0` |
| `test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest` | Passes for `lint` and `lint-all` with `vertebra._databricks` |

## Verification

```bash
make -n databricks-test >/dev/null && make -n databricks-wheel-check >/dev/null
uv run --no-sync ruff check tools/scripts/build_ci_wheels.py tools/scripts/verify_storage_wheel.py
uv run --no-sync mypy tools/scripts/build_ci_wheels.py tools/scripts/verify_storage_wheel.py
uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py -k makefile -q --tb=short
```

## Acceptance Criteria

- Both scripts list `databricks` beside `bigquery` and `spanner`.
- Every `Makefile` build and stubtest list includes the crate or module.
- Both dry runs exit `0`.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build driver.
[^storage-verify]: `tools/scripts/verify_storage_wheel.py` — Companion wheel isolation verifier.
[^makefile]: `Makefile` — Repository build and check targets.
[^bench-infra-tests]: `src/py/tests/unit/test_bench_infrastructure.py` — Makefile lint `expected_exts` and `db-conformance` usage assertions.
