---
type: Task
id: "ch03-db2:t22"
chapter_id: ch03-db2
title: "Wire workspace Cargo, root pyproject extras, and CI wheel builder"
description: "Add vertebra-db2 to src/rs/Cargo.toml, pyproject.toml extras/uv sources/maturin exclude/bumpversion, and tools/scripts/build_ci_wheels.py."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t15"
  - "ch03-db2:t21"
read_set:
  - "src/rs/Cargo.toml:1-25"
  - "pyproject.toml:125-162"
  - "pyproject.toml:279-324"
  - "pyproject.toml:474-484"
  - "tools/scripts/build_ci_wheels.py:50-82"
  - "tools/scripts/build_ci_wheels.py:268-295"
files:
  - pyproject.toml
  - uv.lock
  - tools/scripts/build_ci_wheels.py
tests: []
estimated_loc: 100
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
commit: null
sources:
  - id: cargo-workspace
    resource: src/rs/Cargo.toml
    title: "Rust workspace member list"
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "CI wheel build and sdist verifier matrix"
tags:
  - db2
  - packaging
  - cargo
  - wiring
---

# Wire workspace Cargo, root pyproject extras, and CI wheel builder

## Objective & Scope Boundary

Register `vertebra-db2` in root `pyproject.toml`, refresh `uv.lock`, and wire `tools/scripts/build_ci_wheels.py` [^cargo-workspace] [^wheel-builder] (`src/rs/Cargo.toml` and `src/rs/Cargo.lock` are already registered in `t01`). Do not touch sibling `src/rs/vertebra-*/pyproject.toml` files (`t23`–`t27`) or `Makefile`/workflows (`t28`). Confirm `ring` from `justybase-db2` adds zero new `ring` edges to sibling `aws-lc-rs`-only crates.

## Bounded Read Manifest

- `src/rs/Cargo.toml:1-25`
- `pyproject.toml:125-162`
- `pyproject.toml:279-324`
- `pyproject.toml:474-484`
- `tools/scripts/build_ci_wheels.py:50-82`
- `tools/scripts/build_ci_wheels.py:268-295`

## Contracts & Edge Cases

- `uv.lock`: refresh cleanly via `uv lock` so CI `uv sync --frozen --no-install-local --all-extras` stays green.
- `pyproject.toml`:
  - Under `[project.optional-dependencies]`, add `db2 = ["vertebra-db2==0.10.0"]` in alphabetical order (and add to any `all` extra if present).
  - Under `[tool.uv.sources]`, add `vertebra-db2 = { path = "src/rs/vertebra-db2", editable = true }`.
  - Under `[tool.maturin].exclude`, add `{ path = "src/py/vertebra/_db2.pyi", format = "wheel" }` in alphabetical order.
  - Add three `[[tool.bumpversion.files]]` blocks matching `vertebra-oracle`:
    1. `pyproject.toml` updating `vertebra-db2=={current_version}`.
    2. `src/rs/vertebra-db2/pyproject.toml` updating `version = "{current_version}"`.
    3. `src/rs/vertebra-db2/pyproject.toml` updating `vertebra-core=={current_version}`.
- `tools/scripts/build_ci_wheels.py`:
  - Import `verify_db2_wheel` alongside `verify_oracle_wheel`.
  - Add `"db2"` to `COMPANION_PACKAGES` and `SDIST_VERIFIED_PACKAGES`.
  - Invoke `verify_db2_wheel.main(["--core-wheel", ..., "--db2-wheel", ..., "--db2-sdist", ...])` matching `verify_oracle_wheel` verification so CI verifies wheel contents, sdist contents, isolated venv fail-loud check, and zero IBM CLI C library linkage.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Rust compile & tests | `cargo test -p vertebra-db2 --quiet` | All unit and offline DRDA replay tests pass. |
| Isolated `ring` audit | `cargo tree -p vertebra-bigquery -e normal -i ring` and `vertebra-mongodb` | Reports zero new `ring` edges in sibling `aws-lc-rs`-only companions (pre-existing `rcgen` `0.14.11` edges in `vertebra-db/dialer` remain unchanged). |
| Extras & metadata parity | `check_extras.py` and `check_package_metadata.py` | Both exit `0`. |
| Debug extension build & stubtest | `maturin develop` + `mypy.stubtest vertebra._db2` | Exits `0` with zero mismatches. |

## Verification

Build `_db2`, run Rust tests, audit `ring` isolation, and verify extras/metadata/stubtest:

```bash
uv lock
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --locked --quiet
cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-bigquery -e normal -i ring
cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -e normal -i ring
uv run --no-sync maturin develop --uv -m src/rs/vertebra-db2/Cargo.toml
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._db2
uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync python tools/scripts/check_package_metadata.py
```

## Acceptance Criteria

- `vertebra-db2` compiles cleanly inside the workspace on Rust `>= 1.98.1` and passes all unit and DRDA replay tests.
- `justybase-db2`'s `ring` dependency stays confined inside `vertebra-db2` without adding `ring` edges to sibling `aws-lc-rs`-only companions (`vertebra-bigquery`, `vertebra-mongodb`, `vertebra-redis`, `vertebra-oracle`).
- `check_extras.py`, `check_package_metadata.py`, and `mypy.stubtest vertebra._db2` exit `0`.

[^cargo-workspace]: `src/rs/Cargo.toml` — Workspace member manifest.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel packaging and verification harness.
