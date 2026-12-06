---
type: Task
id: "ch03-db2:t29"
chapter_id: ch03-db2
title: "Wire root pyproject extras and CI wheel builder"
description: "Add the db2 extra, uv source, wheel exclude, and bumpversion entries to root pyproject.toml, refresh uv.lock, and wire build_ci_wheels.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t21"
  - "ch03-db2:t22"
  - "ch03-db2:t28"
read_set:
  - "pyproject.toml:85-160"
  - "pyproject.toml:279-324"
  - "pyproject.toml:420-650"
  - "tools/scripts/build_ci_wheels.py::COMPANION_PACKAGES"
  - "tools/scripts/build_ci_wheels.py::SDIST_VERIFIED_PACKAGES"
files:
  - pyproject.toml
  - uv.lock
  - tools/scripts/build_ci_wheels.py
tests: []
estimated_loc: 90
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T23:30:00Z"
commit: null
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel build and sdist verifier matrix"
  - id: root-pyproject
    resource: pyproject.toml
    title: "Root extras, uv sources, maturin excludes, and bumpversion"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - packaging
  - wiring
---

# Wire root pyproject extras and CI wheel builder

## Objective & Scope Boundary

Register `vertebra-db2` in root `pyproject.toml`, refresh `uv.lock`, and wire `tools/scripts/build_ci_wheels.py` [^root-pyproject] [^wheel-builder]. The workspace member and `Cargo.lock` were added in `t01`. Sibling manifests belong to `t30`; `Makefile` and workflows belong to `t31`.

## Bounded Read Manifest

- `pyproject.toml:85-160` (`[project.optional-dependencies]`)
- `pyproject.toml:279-324` (`[tool.uv.sources]`, `[tool.maturin]`)
- `pyproject.toml:420-650` (`[tool.bumpversion]`)
- `build_ci_wheels.py::COMPANION_PACKAGES` and `::SDIST_VERIFIED_PACKAGES`

## Contracts & Edge Cases

- `db2 = ["vertebra-db2==<current>"]` in alphabetical order, plus any aggregate extra; `<current>` is `[tool.bumpversion].current_version` (`0.11.0` at `ca4b96e4`).
- `[tool.uv.sources]`: `vertebra-db2 = { path = "src/rs/vertebra-db2", editable = true }`.
- `[tool.maturin].exclude`: `{ path = "src/py/vertebra/_db2.pyi", format = "wheel" }` in order.
- Three `[[tool.bumpversion.files]]` blocks matching `vertebra-oracle`: root `vertebra-db2=={current_version}`, `src/rs/vertebra-db2/pyproject.toml` `version = "{current_version}"`, and its `vertebra-core=={current_version}`.
- `build_ci_wheels.py`: import `verify_db2_wheel`, add `"db2"` to `COMPANION_PACKAGES` and `SDIST_VERIFIED_PACKAGES`, and call `verify_db2_wheel.main([...])` like `verify_oracle_wheel`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pins match bumpversion | Root `db2` extra and `src/rs/vertebra-db2/pyproject.toml` | Both use `current_version`. |
| Extras and metadata | `check_extras.py`, `check_package_metadata.py` | Exit `0`. |
| Lock | `uv lock --check` | Exit `0`. |

## Verification

```bash
uv lock
uv run --no-sync python -c "import tomllib, pathlib; r = tomllib.loads(pathlib.Path('pyproject.toml').read_text()); v = r['tool']['bumpversion']['current_version']; assert r['project']['optional-dependencies']['db2'] == [f'vertebra-db2=={v}']"
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync python tools/scripts/check_package_metadata.py
uv run --no-sync ruff check tools/scripts/build_ci_wheels.py
```

## Acceptance Criteria

- Root extras, sources, excludes, and bumpversion entries cover `vertebra-db2`.
- `build_ci_wheels.py` runs the Db2 verifier for wheel and sdist.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build and sdist verifier matrix.
[^root-pyproject]: `pyproject.toml` — Root extras, uv sources, maturin excludes, and bumpversion.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
