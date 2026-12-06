---
type: Task
id: "ch03-db2:t29"
chapter_id: ch03-db2
title: "Wire root pyproject extras, verify_wheels.py, and CI wheel builder"
description: "Add the db2 extra, uv source, wheel exclude, and bumpversion entries to root pyproject.toml, refresh uv.lock, register db2 in verify_wheels.py, and wire build_ci_wheels.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t21"
  - "ch03-db2:t28"
read_set:
  - "pyproject.toml:85-160"
  - "pyproject.toml:279-324"
  - "pyproject.toml:420-648"
  - "tools/scripts/verify_wheels.py::COMPANION_SPECS"
  - "tools/scripts/build_ci_wheels.py::COMPANION_PACKAGES"
  - "tools/scripts/build_ci_wheels.py::SDIST_VERIFIED_PACKAGES"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py"
files:
  - pyproject.toml
  - uv.lock
  - tools/scripts/verify_wheels.py
  - tools/scripts/build_ci_wheels.py
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
estimated_loc: 120
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel build and sdist verifier matrix"
  - id: root-pyproject
    resource: pyproject.toml
    title: "Root extras, uv sources, maturin excludes, and bumpversion"
  - id: cleanup-wheels
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md
    title: "Table-driven verify_wheels.py CompanionWheelSpec and forbidden_native_libs contract"
  - id: optional-wheels-test
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Wheel verifier and companion isolation unit tests"
tags:
  - db2
  - packaging
  - wiring
---

# Wire root pyproject extras, `verify_wheels.py`, and CI wheel builder

## Objective & Scope Boundary

Register `vertebra-db2` in root `pyproject.toml`, refresh `uv.lock`, add the `"db2"` table entry (with `forbidden_native_libs` for IBM CLI libraries) to `tools/scripts/verify_wheels.py`, wire `tools/scripts/build_ci_wheels.py`, and add synthetic verifier unit tests in `src/py/tests/unit/db/test_optional_driver_wheels.py` [^root-pyproject] [^wheel-builder] [^cleanup-wheels] [^optional-wheels-test]. The workspace member and `Cargo.lock` were added in `t01`. Sibling manifests belong to `t30`; `Makefile` and workflows belong to `t31`.

## Bounded Read Manifest

- `pyproject.toml:85-160` (`[project.optional-dependencies]`)
- `pyproject.toml:279-324` (`[tool.uv.sources]`, `[tool.maturin]`)
- `pyproject.toml:420-648` (`[tool.bumpversion]`)
- `tools/scripts/verify_wheels.py::COMPANION_SPECS`
- `build_ci_wheels.py::COMPANION_PACKAGES` and `::SDIST_VERIFIED_PACKAGES`
- `src/py/tests/unit/db/test_optional_driver_wheels.py`

## Contracts & Edge Cases

- `db2 = ["vertebra-db2==<current>"]` in alphabetical order, plus any aggregate extra; `<current>` is `[tool.bumpversion].current_version` (`0.11.0` at `a75234db`).
- `[tool.uv.sources]`: `vertebra-db2 = { path = "src/rs/vertebra-db2", editable = true }`.
- `[tool.maturin].exclude`: `{ path = "src/py/vertebra/_db2.pyi", format = "wheel" }` in order.
- Three `[[tool.bumpversion.files]]` blocks matching `vertebra-oracle`: root `vertebra-db2=={current_version}`, `src/rs/vertebra-db2/pyproject.toml` `version = "{current_version}"`, and its `vertebra-core=={current_version}`.
- `tools/scripts/verify_wheels.py`: register `"db2"` in `COMPANION_SPECS` (~10 lines) following the `oracle` entry [^cleanup-wheels], specifying `forbidden_native_libs=("libdb2", "libdb2o", "libdb2clixml4c", "libibm_db")`, core adapter requirement `vertebra/db/adapters/db2/driver.py`, stub `vertebra/_db2.pyi`, binary prefix `vertebra/_db2`, and required sdist entries (`Cargo.toml`, `pyproject.toml`, `build.rs`, `README.md`, `src/lib.rs`).
- `tools/scripts/build_ci_wheels.py`: add `"db2"` to `COMPANION_PACKAGES` and `SDIST_VERIFIED_PACKAGES` so `verify_prebuilt_wheels` invokes `verify_wheels` for `"db2"`.
- `src/py/tests/unit/db/test_optional_driver_wheels.py`: add synthetic archive tests for the `"db2"` spec covering clean core wheel, leaked `_db2.pyi` in core wheel, forbidden IBM library stem (`libdb2.so`) in `_db2` binary, sibling stub leakage, and incomplete sdist.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pins match bumpversion | Root `db2` extra and `src/rs/vertebra-db2/pyproject.toml` | Both use `current_version`. |
| Extras and metadata | `check_extras.py`, `check_package_metadata.py` | Exit `0`. |
| Synthetic Db2 wheel verifier | `test_optional_driver_wheels.py -k db2` | Rejects `libdb2` linkage, leaked stubs, and incomplete sdist. |
| Lock | `uv lock --check` | Exit `0`. |

## Verification

```bash
uv lock
uv run --no-sync python -c "import tomllib, pathlib; r = tomllib.loads(pathlib.Path('pyproject.toml').read_text()); v = r['tool']['bumpversion']['current_version']; assert r['project']['optional-dependencies']['db2'] == [f'vertebra-db2=={v}']"
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync python tools/scripts/check_package_metadata.py
uv run --no-sync ruff check tools/scripts/verify_wheels.py tools/scripts/build_ci_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -k db2 -q --tb=short
```

## Acceptance Criteria

- Root extras, sources, excludes, and bumpversion entries cover `vertebra-db2`.
- `tools/scripts/verify_wheels.py` (`COMPANION_SPECS["db2"]`) rejects all four IBM CLI library stems and verifies wheel, sdist, and isolated venv contracts.
- `build_ci_wheels.py` verifies `db2` through `verify_wheels.py`.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build and sdist verifier matrix.
[^root-pyproject]: `pyproject.toml` — Root extras, uv sources, maturin excludes, and bumpversion.
[^cleanup-wheels]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md` — Table-driven `verify_wheels.py` `CompanionWheelSpec` and `forbidden_native_libs` contract.
[^optional-wheels-test]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Wheel verifier and companion isolation unit tests.
