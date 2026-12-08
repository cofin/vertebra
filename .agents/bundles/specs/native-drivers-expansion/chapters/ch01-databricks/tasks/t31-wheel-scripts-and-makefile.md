---
type: Task
id: "ch01-databricks:t31"
chapter_id: ch01-databricks
title: "Wire wheel scripts and Makefile targets"
description: "Register databricks in build_ci_wheels.py and consolidated verify_wheels.py, and add databricks to Makefile EXTENSIONS, WHEEL_PACKAGES, and databricks-test."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t30"
  - "ch01-databricks:t33"
read_set:
  - "tools/scripts/build_ci_wheels.py:50-80"
  - "tools/scripts/verify_wheels.py"
  - "Makefile"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py:212-260"
files:
  - tools/scripts/build_ci_wheels.py
  - tools/scripts/verify_wheels.py
  - Makefile
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
estimated_loc: 65
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel and sdist build list"
  - id: cleanup-wheels
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md
    title: "Consolidated table-driven verify_wheels.py and WHEEL_PACKAGES contract"
  - id: cleanup-makefile
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md
    title: "Variable-driven EXTENSIONS and STUBTEST_MODULES Makefile recipes"
  - id: makefile
    resource: Makefile
    title: "Build, stubtest, and wheel-check targets"
  - id: wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Optional wheel verifier unit test suite"
tags:
  - databricks
  - packaging
  - makefile
---

# Wire wheel scripts and Makefile targets

## Objective & Scope Boundary

Add `databricks` to `tools/scripts/build_ci_wheels.py` [^wheel-builder], `tools/scripts/verify_wheels.py` [^cleanup-wheels], and the variable-driven `Makefile` targets (`REQ-01`, `REQ-05`) [^cleanup-makefile] [^makefile].

Workflows and `test_optional_driver_wheels.py` additions belong to `t32` and `t34`. Do not touch `test_bench_infrastructure.py` (its Makefile config-pin assertions are removed in `release-debt-cleanup`).

## Bounded Read Manifest

- `tools/scripts/build_ci_wheels.py:50-80` — `COMPANION_PACKAGES`, `SDIST_VERIFIED_PACKAGES` [^wheel-builder].
- `tools/scripts/verify_wheels.py` — `CompanionPackage`, `CompanionWheelSpec`, `COMPANION_SPECS`, `STANDALONE_SPECS` [^cleanup-wheels].
- `Makefile` — `EXTENSIONS`, `STUBTEST_MODULES`, `WHEEL_PACKAGES`, `%-wheel-check`, `dev-ext`, and engine `*-test` targets [^cleanup-makefile] [^makefile].
- `src/py/tests/unit/db/test_optional_driver_wheels.py:212-260` — Wheel verifier contract tests [^wheel-tests].

## Contracts & Edge Cases

- `build_ci_wheels.py`: add `"databricks"` to `COMPANION_PACKAGES` and `SDIST_VERIFIED_PACKAGES`.
- `tools/scripts/verify_wheels.py`:
  - Add `"databricks"` to `CompanionPackage` and `COMPANION_SPECS` (alphabetical beside `bigquery` and `spanner`): `crate_dir="src/rs/vertebra-databricks"`, `module_name="vertebra._databricks"`, `stub_entry="vertebra/_databricks.pyi"`, `binary_prefix="vertebra/_databricks"`, `core_sentinel="vertebra/db/adapters/databricks/driver.py"`, `install_target="vertebra-core[databricks]"`, `exports=("SyncDatabricksClient", "AsyncDatabricksClient", "SyncDatabricksCursor", "AsyncDatabricksCursor", "FREE_THREADED", "GIL_USED")`, `leaked_core_attr="SyncDatabricksClient"`.
  - `preinstall_probe` asserts `MissingDependencyError` with `install_package == "vertebra-core[databricks]"`; `postinstall_probe` asserts both clients exist and `GIL_USED is False`.
- `Makefile`:
  - Add `databricks` to `EXTENSIONS` (automatically wiring `dev`, `build`, `dev-ext`, and `STUBTEST_MODULES` for `stubtest`, `lint`, and `lint-all`) [^cleanup-makefile].
  - Add `databricks` to `WHEEL_PACKAGES` (automatically wiring `databricks-wheel-check` to `tools/scripts/verify_wheels.py --package databricks`) [^cleanup-wheels].
  - Add `databricks-test` (listed in `.PHONY` with a `##` help comment): runs `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --quiet`, `uv run --no-sync python -m mypy.stubtest vertebra._databricks`, and `uv run --no-sync pytest src/py/tests/unit/db/adapters/databricks/ -q --tb=short`.
  - No `db-conformance` engine (Databricks has no container).

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `make -n databricks-test` and `make -n databricks-wheel-check` | Exit `0`; `databricks-wheel-check` invokes `verify_wheels.py --package databricks` |
| `make -n stubtest` | Includes `vertebra._databricks` via `STUBTEST_MODULES` |
| `ruff check` and `mypy` on edited scripts | Exit `0` |
| `src/py/tests/unit/db/test_optional_driver_wheels.py` | Existing verifier suite passes with `databricks` registered [^wheel-tests] |

## Verification

```bash
make -n databricks-test >/dev/null && make -n databricks-wheel-check >/dev/null && make -n stubtest | grep -q "vertebra._databricks"
uv run --no-sync ruff check tools/scripts/build_ci_wheels.py tools/scripts/verify_wheels.py
uv run --no-sync mypy tools/scripts/build_ci_wheels.py tools/scripts/verify_wheels.py
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short
```

## Acceptance Criteria

- Both `build_ci_wheels.py` and `verify_wheels.py` register `databricks` beside `bigquery` and `spanner`.
- `Makefile` includes `databricks` in `EXTENSIONS`, `WHEEL_PACKAGES`, and `databricks-test` pointing at `src/py/tests/unit/db/adapters/databricks/`.
- Dry runs, lint, mypy, and `test_optional_driver_wheels.py` exit `0`.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build driver.
[^cleanup-wheels]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md` — Consolidated `verify_wheels.py` and `WHEEL_PACKAGES` contract.
[^cleanup-makefile]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md` — Variable-driven `EXTENSIONS` and `STUBTEST_MODULES` Makefile recipes.
[^makefile]: `Makefile` — Repository build and check targets.
[^wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Optional wheel verifier unit test suite.
