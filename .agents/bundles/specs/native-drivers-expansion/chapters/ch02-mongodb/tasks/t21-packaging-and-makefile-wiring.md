---
type: Task
id: "ch02-mongodb:t21"
chapter_id: ch02-mongodb
title: "Wire mongodb extra, bumpversion pins, build_ci_wheels.py, and Makefile targets"
description: "Register the mongodb optional extra, editable source, bumpversion entries, CI wheel builder lists, and Makefile mongodb-test and mongodb-wheel-check targets."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t17"
  - "ch02-mongodb:t18"
  - "ch02-mongodb:t19"
  - "ch02-mongodb:t20"
read_set:
  - "pyproject.toml:126-165"
  - "pyproject.toml:279-325"
  - "pyproject.toml:500-645"
  - "tools/scripts/build_ci_wheels.py:50-82"
  - "Makefile:162-205"
  - "Makefile:244-277"
  - "Makefile:382-398"
  - "Makefile:464-508"
files:
  - pyproject.toml
  - uv.lock
  - tools/scripts/build_ci_wheels.py
  - Makefile
tests: []
estimated_loc: 75
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: root-pyproject
    resource: pyproject.toml
    title: "Optional extras, uv sources, maturin excludes, and bumpversion config"
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "COMPANION_PACKAGES and STANDALONE_CHECKS tuples"
  - id: makefile
    resource: Makefile
    title: "Build, stubtest, engine test, and wheel verification targets"
tags:
  - packaging
  - makefile
  - mongodb
---

# t21 — Wire `mongodb` extra, `bumpversion` pins, `build_ci_wheels.py`, and `Makefile` targets

## Objective & Scope Boundary

Wire `vertebra-mongodb` into root `pyproject.toml`, `tools/scripts/build_ci_wheels.py`, and `Makefile` so users can install `vertebra-core[mongodb]` and developers run `make dev-ext EXT=mongodb`, `make mongodb-test`, and `make mongodb-wheel-check` [^root-pyproject] [^wheel-builder] [^makefile]. Do not touch GitHub Actions workflows (`t22`) here.

## Bounded Read Manifest

- `pyproject.toml:126-165` — `[project.optional-dependencies]` companion extras.
- `pyproject.toml:279-325` — `[tool.uv.sources]` editable links and `[tool.maturin].exclude` wheel stubs.
- `pyproject.toml:500-645` — `[[tool.bumpversion.files]]` triples per companion wheel.
- `tools/scripts/build_ci_wheels.py:50-82` — `COMPANION_PACKAGES` and `STANDALONE_CHECKS`.
- `Makefile:162-205` — `dev` and `build` cargo excludes and `maturin develop` lines.
- `Makefile:244-277` — `py-test`, `stubtest`, `dev-ext`, and `db-conformance`.
- `Makefile:382-398` — `valkey-test` and `valkey-wheel-check` templates.
- `Makefile:464-508` — `lint` and `lint-all` extension presence check and `mypy.stubtest`.

## Contracts & Edge Cases

- **`pyproject.toml`:**
  - Add `mongodb = ["vertebra-mongodb==0.10.0"]` alphabetically under `[project.optional-dependencies]`.
  - Add `vertebra-mongodb = { path = "src/rs/vertebra-mongodb", editable = true }` under `[tool.uv.sources]`.
  - Add `{ path = "src/py/vertebra/_mongodb.pyi", format = "wheel" }` alphabetically under `[tool.maturin].exclude`.
  - Add three `[[tool.bumpversion.files]]` blocks: `vertebra-mongodb=={current_version}` in `pyproject.toml`, `version = "{current_version}"` in `src/rs/vertebra-mongodb/pyproject.toml`, and `vertebra-core=={current_version}` in `src/rs/vertebra-mongodb/pyproject.toml`.
- **`uv.lock`:** refresh via `uv lock` so CI `uv sync --frozen --no-install-local --all-extras` passes.
- **`tools/scripts/build_ci_wheels.py`:**
  - Add `"mongodb"` to `COMPANION_PACKAGES`.
  - Add `StandaloneWheelCheck(package="mongodb", forbid_python_files=True)` to `STANDALONE_CHECKS`.
- **`Makefile`:**
  - Exclude `--exclude vertebra-mongodb` from non-extension workspace `cargo build` lines in `dev` and `build`, and add `maturin develop` lines for `src/rs/vertebra-mongodb/Cargo.toml`.
  - Append `vertebra._mongodb` to every `mypy.stubtest` and `importlib.util.find_spec` extension list (`py-test`, `stubtest`, `lint`, `lint-all`).
  - Add `mongodb` to `dev-ext` and `db-conformance` usage lines.
  - Add `.PHONY: mongodb-test` running `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --locked`, `mypy.stubtest vertebra._mongodb`, and targeted pytest (`test_optional_driver_wheels.py`, `test_mongodb_bson.py`, `test_mongodb_config.py`, `test_mongodb_sync_driver.py`, `test_mongodb_async_driver.py`, `test_driver_conformance.py -k "mongodb and not docker"`).
  - Add `.PHONY: mongodb-wheel-check` building into `/tmp/vtb-wheels-mongodb` and verifying with `tools/scripts/_wheel_verify.py --wheel-glob "vertebra_mongodb-*.whl" --extension-prefix "vertebra/_mongodb" --forbid-python-files`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Extras parity | `tools/scripts/check_extras.py` | Exit `0` matching `extra="mongodb"` in `core.py` |
| Package metadata | `tools/scripts/check_package_metadata.py` | Exit `0` |
| Wheel isolation | `make mongodb-wheel-check` | Wheel ships only `vertebra/_mongodb*.so` and `vertebra/_mongodb.pyi`, zero `.py` files |
| Stubtest | `make stubtest` | Exit `0` across all installed extensions including `vertebra._mongodb` |

## Verification

```bash
# Refresh lockfile and verify optional dependency parity and PyPI metadata
uv lock
uv run --no-sync python tools/scripts/check_extras.py
uv run --no-sync python tools/scripts/check_package_metadata.py

# Build vertebra-mongodb wheel and verify archive isolation
make mongodb-wheel-check

# Confirm build_ci_wheels includes mongodb cleanly
uv run --no-sync ruff check tools/scripts/build_ci_wheels.py
uv run --no-sync mypy tools/scripts/build_ci_wheels.py
```

## Acceptance Criteria

- [ ] `check_extras.py` and `check_package_metadata.py` exit `0`.
- [ ] `make mongodb-wheel-check` verifies the wheel contains zero `.py` files and no sibling `.pyi` stubs.
- [ ] `Makefile` includes `mongodb-test`, `mongodb-wheel-check`, and `vertebra._mongodb` in every `stubtest` recipe.
- [ ] `pyproject.toml` includes all three `bumpversion` blocks for `vertebra-mongodb`.

[^root-pyproject]: `pyproject.toml` — Core distribution manifest and `bumpversion` configuration.
[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build and verification matrix.
[^makefile]: `Makefile` — Polyglot developer build and check targets.
