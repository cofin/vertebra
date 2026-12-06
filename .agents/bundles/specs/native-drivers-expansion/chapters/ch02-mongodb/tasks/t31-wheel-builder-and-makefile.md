---
type: Task
id: "ch02-mongodb:t31"
chapter_id: ch02-mongodb
title: "Wire vertebra-mongodb into verify_wheels.py, build_ci_wheels.py, and Makefile targets"
description: "Register mongodb in verify_wheels.py and build_ci_wheels.py, update variable-driven Makefile EXTENSIONS, WHEEL_PACKAGES, db-conformance, and mongodb-test, and extend test_optional_driver_wheels.py."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: static_validation
depends_on:
  - "ch02-mongodb:t29"
  - "ch02-mongodb:t30"
read_set:
  - "tools/scripts/verify_wheels.py::STANDALONE_SPECS"
  - "tools/scripts/build_ci_wheels.py:50-82"
  - "Makefile"
  - "src/py/tests/unit/db/test_optional_driver_wheels.py"
  - "src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
files:
  - tools/scripts/verify_wheels.py
  - tools/scripts/build_ci_wheels.py
  - Makefile
tests:
  - src/py/tests/unit/db/test_optional_driver_wheels.py
  - src/py/tests/unit/tools/test_bench_infrastructure.py
estimated_loc: 75
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "COMPANION_PACKAGES and verify_prebuilt_wheels dispatch"
  - id: wheel-verifier-plan
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md
    title: "Consolidated verify_wheels.py tables and Makefile %-wheel-check pattern"
  - id: makefile-plan
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md
    title: "Variable-driven Makefile EXTENSIONS and STUBTEST_MODULES"
  - id: makefile
    resource: Makefile
    title: "Developer build, stubtest, engine test, and wheel verification targets"
  - id: optional-wheel-tests
    resource: src/py/tests/unit/db/test_optional_driver_wheels.py
    title: "Wheel verifier unit tests"
tags:
  - packaging
  - makefile
  - mongodb
---

# t31 — Wire `vertebra-mongodb` into `verify_wheels.py`, `build_ci_wheels.py`, and `Makefile` targets

## Objective & Scope Boundary

Register `mongodb` in `tools/scripts/verify_wheels.py` and `tools/scripts/build_ci_wheels.py`, extend the unit tests in `src/py/tests/unit/db/test_optional_driver_wheels.py`, and wire `mongodb` into the variable-driven `Makefile` so developers run `make dev-ext EXT=mongodb`, `make mongodb-test`, and `make mongodb-wheel-check` [^wheel-builder] [^wheel-verifier-plan] [^makefile-plan] [^makefile] [^optional-wheel-tests]. Root `pyproject.toml` already carries the extra from `t24`. GitHub workflows live in `t32`.

## Bounded Read Manifest

- `tools/scripts/verify_wheels.py::STANDALONE_SPECS` — Table-driven `COMPANION_SPECS` / `STANDALONE_SPECS` wheel verifier.
- `tools/scripts/build_ci_wheels.py:50-82` — `COMPANION_PACKAGES` and `verify_prebuilt_wheels`.
- `Makefile` — Variable-driven `EXTENSIONS`, `WHEEL_PACKAGES`, `STUBTEST_MODULES`, `dev-ext`, `db-conformance`, and engine `*-test` targets.
- `src/py/tests/unit/db/test_optional_driver_wheels.py` — Wheel verifier table and archive isolation tests.
- `src/py/tests/unit/tools/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two` — Asserts the `db-conformance` missing-engine usage prefix.

## Contracts & Edge Cases

- `tools/scripts/verify_wheels.py`: register `"mongodb"` in `STANDALONE_SPECS` (or `COMPANION_SPECS`, matching sibling pure-Rust extensions like `redis` and `valkey`) with `wheel_glob="vertebra_mongodb-*.whl"`, `extension_prefix="vertebra/_mongodb"`, and `forbid_python_files=True`, and add corresponding unit coverage in `src/py/tests/unit/db/test_optional_driver_wheels.py` [^wheel-verifier-plan].
- `tools/scripts/build_ci_wheels.py`: add `"mongodb"` to `COMPANION_PACKAGES` so `build_ci_wheels.py build` and `verify` include `vertebra-mongodb` [^wheel-builder].
- `Makefile` (post-`ch12:t16` variable-driven composition [^makefile-plan]):
  - Add `mongodb` to `EXTENSIONS` (automatically covers `dev`, `build`, cargo `--exclude`, and `STUBTEST_MODULES`).
  - Add `mongodb` to `WHEEL_PACKAGES` (automatically provides `mongodb-wheel-check` via the `%-wheel-check:` pattern recipe calling `verify_wheels.py --package mongodb`).
  - Add `mongodb` to the `dev-ext` usage line and append `mongodb` at the end of the `db-conformance` `ENGINE is required:` usage list so `test_db_conformance_missing_engine_exits_two` keeps its asserted literal prefix `duckdb, mysql, mariadb, mssql, oracle`.
  - Add `mongodb-test` target running `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --locked`, `uv run --no-sync python -m mypy.stubtest vertebra._mongodb`, and `uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/ src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/integration/db/test_driver_conformance.py -k "not integration or document" -q --tb=short` (or the directory-scoped MongoDB unit + document conformance command matching sibling engine `*-test` targets; live tests skip without a DSN or Docker).
- Do NOT touch deleted Makefile config-pin tests (removed by `release-debt-cleanup` PA-26); only run `test_db_conformance_missing_engine_exits_two` in `src/py/tests/unit/tools/test_bench_infrastructure.py` to confirm exit code and usage prefix.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Wheel verifier spec | `test_optional_driver_wheels.py` | Verifies `mongodb` entry in `verify_wheels.py` |
| `db-conformance` usage | `test_bench_infrastructure.py -k db_conformance_missing_engine` | Passes with exit code `2` and expected prefix |
| Target resolution | `make -n mongodb-test mongodb-wheel-check dev-ext EXT=mongodb stubtest` | Exit `0`; `vertebra._mongodb` included in `stubtest` |
| Tooling lint | `ruff check` and `mypy` on `verify_wheels.py` and `build_ci_wheels.py` | Exit `0` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py src/py/tests/unit/tools/test_bench_infrastructure.py -k "optional_driver or db_conformance_missing_engine" -q --tb=short
make -n mongodb-test mongodb-wheel-check dev-ext EXT=mongodb stubtest >/dev/null
uv run --no-sync ruff check tools/scripts/verify_wheels.py tools/scripts/build_ci_wheels.py src/py/tests/unit/db/test_optional_driver_wheels.py
uv run --no-sync mypy tools/scripts/verify_wheels.py tools/scripts/build_ci_wheels.py
```

## Acceptance Criteria

- [ ] `verify_wheels.py` and `build_ci_wheels.py` include `mongodb` and pass `test_optional_driver_wheels.py`.
- [ ] `Makefile` includes `mongodb` in `EXTENSIONS`, `WHEEL_PACKAGES`, `dev-ext`, `db-conformance`, and defines `mongodb-test` targeting `src/py/tests/unit/db/adapters/mongodb/`.
- [ ] `make -n` dry-runs and `test_db_conformance_missing_engine_exits_two` pass.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — CI wheel build and verification CLI.
[^wheel-verifier-plan]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t12-tools-wheel-verifier-consolidation.md` — Consolidated `verify_wheels.py` tables and `%-wheel-check` pattern.
[^makefile-plan]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch12-tooling-enforcement/tasks/t16-makefile-compose-lint-and-build.md` — Variable-driven `EXTENSIONS` and `STUBTEST_MODULES`.
[^makefile]: `Makefile` — Developer build and check targets.
[^optional-wheel-tests]: `src/py/tests/unit/db/test_optional_driver_wheels.py` — Wheel verifier unit tests.
