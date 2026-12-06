---
type: Task
id: "ch02-mongodb:t31"
chapter_id: ch02-mongodb
title: "Wire vertebra-mongodb into build_ci_wheels.py and Makefile targets"
description: "Add mongodb to COMPANION_PACKAGES and STANDALONE_CHECKS, add Makefile dev, build, stubtest, lint, mongodb-test, and mongodb-wheel-check wiring, and extend the Makefile lint test."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t29"
  - "ch02-mongodb:t30"
read_set:
  - "tools/scripts/build_ci_wheels.py:50-82"
  - "Makefile:163-205"
  - "Makefile:244-277"
  - "Makefile:383-398"
  - "Makefile:449-530"
  - "src/py/tests/unit/test_bench_infrastructure.py:325-353"
files:
  - tools/scripts/build_ci_wheels.py
  - Makefile
tests:
  - src/py/tests/unit/test_bench_infrastructure.py
estimated_loc: 90
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T22:00:00Z"
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "COMPANION_PACKAGES and STANDALONE_CHECKS tuples"
  - id: makefile
    resource: Makefile
    title: "Build, stubtest, engine test, and wheel verification targets"
  - id: bench-infra-tests
    resource: src/py/tests/unit/test_bench_infrastructure.py
    title: "Makefile lint target extension list assertion"
tags:
  - packaging
  - makefile
  - mongodb
---

# t31 — Wire `vertebra-mongodb` into `build_ci_wheels.py` and `Makefile` targets

## Objective & Scope Boundary

Wire `vertebra-mongodb` into `tools/scripts/build_ci_wheels.py` and `Makefile` so developers run `make dev-ext EXT=mongodb`, `make mongodb-test`, and `make mongodb-wheel-check` [^wheel-builder] [^makefile]. Root `pyproject.toml` already carries the extra from `t24`. GitHub workflows live in `t32`.

## Bounded Read Manifest

- `tools/scripts/build_ci_wheels.py:50-82` — `COMPANION_PACKAGES` and `STANDALONE_CHECKS`.
- `Makefile:163-205` — `dev` and `build` cargo excludes and `maturin develop` lines.
- `Makefile:244-277` — `py-test`, `stubtest`, `dev-ext`, `db-conformance`.
- `Makefile:383-398` — `valkey-test` and `valkey-wheel-check` templates.
- `Makefile:449-530` — `lint` and `lint-all` extension checks and `mypy.stubtest`.
- `src/py/tests/unit/test_bench_infrastructure.py:325-353` — `expected_exts` for lint targets [^bench-infra-tests].

## Contracts & Edge Cases

- `build_ci_wheels.py`: add `"mongodb"` to `COMPANION_PACKAGES` and `StandaloneWheelCheck(package="mongodb", forbid_python_files=True)` to `STANDALONE_CHECKS`.
- `Makefile`:
  - Add `--exclude vertebra-mongodb` to the non-extension `cargo build` lines in `dev` and `build`, plus `maturin develop` lines for `src/rs/vertebra-mongodb/Cargo.toml`.
  - Append `vertebra._mongodb` to every `mypy.stubtest` and `find_spec` list (`py-test`, `stubtest`, `lint`, `lint-all`).
  - Add `mongodb` to the `dev-ext` usage line and to the `db-conformance` `ENGINE is required:` usage list; append it at the end of the list, because `test_db_conformance_missing_engine_exits_two` asserts the literal prefix `duckdb, mysql, mariadb, mssql, oracle`.
  - Add `mongodb-test`: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --locked`, `mypy.stubtest vertebra._mongodb`, and pytest over `test_mongodb_*.py`, `test_optional_driver_wheels.py`, and `test_driver_conformance.py -k document` (live tests skip without a DSN or Docker).
  - Add `mongodb-wheel-check`: build into `/tmp/vtb-wheels-mongodb` and run `tools/scripts/_wheel_verify.py --wheel-glob "vertebra_mongodb-*.whl" --extension-prefix "vertebra/_mongodb" --forbid-python-files`.
- `test_bench_infrastructure.py`: add `"vertebra._mongodb"` to `expected_exts`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Makefile lint lists | `test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest` | Passes with `vertebra._mongodb` |
| Target resolution | `make -n mongodb-test mongodb-wheel-check` | Exit `0` |
| Wheel builder | `ruff check` and `mypy` on `build_ci_wheels.py` | Exit `0` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py -k "makefile or db_conformance_missing_engine" -q --tb=short
make -n mongodb-test mongodb-wheel-check dev-ext EXT=mongodb
uv run --no-sync ruff check tools/scripts/build_ci_wheels.py src/py/tests/unit/test_bench_infrastructure.py
uv run --no-sync mypy tools/scripts/build_ci_wheels.py
```

## Acceptance Criteria

- [ ] `COMPANION_PACKAGES` and `STANDALONE_CHECKS` include `mongodb`.
- [ ] `Makefile` has `mongodb-test`, `mongodb-wheel-check`, and `vertebra._mongodb` in every stubtest and lint list.
- [ ] The Makefile lint test passes with the new module.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build and verification matrix.
[^makefile]: `Makefile` — Developer build and check targets.
[^bench-infra-tests]: `src/py/tests/unit/test_bench_infrastructure.py` — Makefile lint target assertions.
