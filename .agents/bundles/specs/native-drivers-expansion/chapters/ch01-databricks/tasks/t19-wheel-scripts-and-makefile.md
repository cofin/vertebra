---
type: Task
id: "ch01-databricks:t19"
chapter_id: ch01-databricks
title: "Wire wheel verification scripts and Makefile targets"
description: "Register databricks in build_ci_wheels.py and verify_storage_wheel.py and add databricks-test, databricks-wheel-check, dev, build, and stubtest Makefile wiring."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch01-databricks:t18"
read_set:
  - "tools/scripts/build_ci_wheels.py:50-80"
  - "tools/scripts/verify_storage_wheel.py:22-98"
  - "Makefile:162-203"
  - "Makefile:243-265"
  - "Makefile:415-425"
files:
  - tools/scripts/build_ci_wheels.py
  - tools/scripts/verify_storage_wheel.py
  - Makefile
tests: []
estimated_loc: 95
plan_revision: 2
plan_commit: 1e737c47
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
    title: "Canonical build, stubtest, and wheel-check targets"
tags:
  - databricks
  - packaging
  - makefile
---

# Wire wheel verification scripts and Makefile targets

## Objective & Scope Boundary

Add `databricks` to `tools/scripts/build_ci_wheels.py`, `tools/scripts/verify_storage_wheel.py`, and `Makefile` (`dev`, `build`, `dev-ext`, `stubtest`, `py-test`, `lint`, `lint-all`, `databricks-test`, and `databricks-wheel-check`) (`REQ-01`, `REQ-05`).

Do not edit GitHub workflows or test files in this task.

## Bounded Read Manifest

- `tools/scripts/build_ci_wheels.py:50-80` — `COMPANION_PACKAGES` and `SDIST_VERIFIED_PACKAGES`.
- `tools/scripts/verify_storage_wheel.py:22-98` — `CompanionPackage` literal and `bigquery` reference `CompanionWheelSpec`.
- `Makefile:162-203` — `dev` and `build` targets (`cargo build --workspace --exclude ...` and `maturin develop`).
- `Makefile:243-265` — `py-test`, `stubtest`, and `dev-ext`.
- `Makefile:415-425` — `bigquery-wheel-check` pattern (also inspect lines `465-507` for `lint` and `lint-all` stubtest lists).

## Contracts & Edge Cases

- `tools/scripts/build_ci_wheels.py`:
  - Add `"databricks"` to `COMPANION_PACKAGES` and `SDIST_VERIFIED_PACKAGES`.
- `tools/scripts/verify_storage_wheel.py`:
  - Extend `CompanionPackage = Literal["storage", "bigquery", "databricks", "spanner", "bundler"]`.
  - Add `"databricks"` entry to `COMPANION_SPECS`: `crate_dir="src/rs/vertebra-databricks"`, `module_name="vertebra._databricks"`, `stub_entry="vertebra/_databricks.pyi"`, `binary_prefix="vertebra/_databricks"`, `core_sentinel="vertebra/db/adapters/databricks/driver.py"`, `install_target="vertebra-core[databricks]"`, `exports=("SyncDatabricksClient", "AsyncDatabricksClient", "SyncDatabricksCursor", "AsyncDatabricksCursor", "FREE_THREADED", "GIL_USED")`, `leaked_core_attr="SyncDatabricksClient"`, `preinstall_probe` asserting `MissingDependencyError` with `install_package == "vertebra-core[databricks]"`, and `postinstall_probe` asserting `SyncDatabricksClient`, `AsyncDatabricksClient`, and `GIL_USED is False`.
- `Makefile`:
  - Add `--exclude vertebra-databricks` to `dev` and `build` `cargo build --workspace` lines and add `maturin develop` lines for `src/rs/vertebra-databricks/Cargo.toml`.
  - Add `vertebra._databricks` to every `mypy.stubtest` and `find_spec` module list (`py-test`, `stubtest`, `lint`, `lint-all`).
  - Add `databricks` to `dev-ext` help text and error message.
  - Add `.PHONY: databricks-test` running `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --quiet`, `mypy.stubtest vertebra._databricks`, and `uv run --no-sync pytest src/py/tests/unit/db/test_databricks*.py src/py/tests/unit/db/test_optional_driver_wheels.py -q --tb=short`.
  - Add `.PHONY: databricks-wheel-check` calling `PYTHONPATH="src/py:." uv run --no-sync python tools/scripts/verify_storage_wheel.py --package databricks`.

## Test Matrix

| Check | Expected Result |
| --- | --- |
| `make -n databricks-test` and `make -n databricks-wheel-check` | Dry-run resolves recipes with exit `0` |
| `parse_packages("databricks")` | Returns `("databricks",)` |
| `mypy` / `ruff check` on edited scripts | Exit `0` |

## Verification

Run dry-run Make checks, script linting, and mypy verification.

```bash
make -n databricks-test >/dev/null && make -n databricks-wheel-check >/dev/null
uv run --no-sync ruff check tools/scripts/build_ci_wheels.py tools/scripts/verify_storage_wheel.py
uv run --no-sync mypy tools/scripts/build_ci_wheels.py tools/scripts/verify_storage_wheel.py
```

## Acceptance Criteria

- `build_ci_wheels.py` and `verify_storage_wheel.py` include `databricks` alongside `bigquery` and `spanner`.
- Every `Makefile` `dev`, `build`, `dev-ext`, and `stubtest` list includes `vertebra-databricks` / `vertebra._databricks`.
- `make -n databricks-test` and `make -n databricks-wheel-check` exit `0`.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build/verify driver.
[^storage-verify]: `tools/scripts/verify_storage_wheel.py` — Companion wheel isolation verifier.
[^makefile]: `Makefile` — Repository build and check targets.
