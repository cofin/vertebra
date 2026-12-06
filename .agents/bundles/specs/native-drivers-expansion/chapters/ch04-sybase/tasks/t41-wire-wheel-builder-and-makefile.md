---
type: Task
id: "ch04-sybase:t41"
chapter_id: ch04-sybase
title: "Wire build_ci_wheels.py and Makefile sybase targets"
description: "Register sybase in build_ci_wheels.py and add Makefile build, dev-ext, stubtest, db-conformance, sybase-test, and sybase-wheel-check entries."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: integration_acceptance
depends_on:
  - "ch04-sybase:t33"
  - "ch04-sybase:t35"
  - "ch04-sybase:t36"
  - "ch04-sybase:t40"
read_set:
  - "tools/scripts/build_ci_wheels.py::COMPANION_PACKAGES"
  - "tools/scripts/build_ci_wheels.py::STANDALONE_CHECKS"
  - "Makefile:164-198"
  - "Makefile:244-272"
  - "Makefile:323-338"
  - "Makefile:449-506"
  - "src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest"
  - "src/py/tests/unit/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
files:
  - tools/scripts/build_ci_wheels.py
  - Makefile
  - src/py/tests/unit/test_bench_infrastructure.py
tests:
  - "src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest"
  - "src/py/tests/unit/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
estimated_loc: 60
plan_revision: 3
plan_commit: ca4b96e4
last_reviewed_commit: null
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: wheel-builder
    resource: tools/scripts/build_ci_wheels.py
    title: "Companion package tuple and standalone wheel checks"
  - id: makefile
    resource: Makefile
    title: "dev, dev-ext, stubtest, lint, mssql-test, and mssql-wheel-check targets"
  - id: bench-infra-tests
    resource: src/py/tests/unit/test_bench_infrastructure.py
    title: "Makefile lint expected_exts and db-conformance usage assertions"
tags:
  - sybase
  - wiring
  - makefile
---

# Wire build_ci_wheels.py and Makefile sybase targets

## Objective & Scope Boundary

Add `sybase` to the wheel builder and every Makefile list that names companion extensions. Re-anchor on the `mssql` entries. [^wheel-builder] [^makefile]

## Bounded Read Manifest

- `tools/scripts/build_ci_wheels.py::COMPANION_PACKAGES`
- `tools/scripts/build_ci_wheels.py::STANDALONE_CHECKS`
- `Makefile:164-198`
- `Makefile:244-272`
- `Makefile:323-338`
- `Makefile:449-506`
- `src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest` and `::test_db_conformance_missing_engine_exits_two` [^bench-infra-tests]

## Contracts & Edge Cases

- `build_ci_wheels.py`: add `"sybase"` to `COMPANION_PACKAGES` and `StandaloneWheelCheck(package="sybase", forbid_python_files=True)` to `STANDALONE_CHECKS`.
- `Makefile`:
  - `--exclude vertebra-sybase` on the non-extension `cargo build` lines of `dev` and `build`; `maturin develop --uv [-r] -m src/rs/vertebra-sybase/Cargo.toml` in both.
  - `sybase` in `dev-ext` help text and dispatch.
  - `vertebra._sybase` in every `find_spec` list and `mypy.stubtest` line (`stubtest`, `lint`, and `lint-all`).
  - `sybase` in the `db-conformance` `ENGINE is required:` usage list and the allowed `ENGINE` list; append it at the end of the list, because `test_db_conformance_missing_engine_exits_two` asserts the literal prefix `duckdb, mysql, mariadb, mssql, oracle`.
  - `sybase-test` mirroring `mssql-test`: `cargo test -p vertebra-sybase --locked`, `mypy.stubtest vertebra._sybase`, and pytest over `test_sybase_*.py`, `test_optional_driver_wheels.py`, `test_sybase_native.py`, and `test_driver_conformance.py -k sybase`.
  - `sybase-wheel-check` mirroring `mssql-wheel-check` into `/tmp/vtb-wheels-sybase` with `--wheel-glob "vertebra_sybase-*.whl" --extension-prefix "vertebra/_sybase" --forbid-python-files`.
- `test_bench_infrastructure.py`: add `"vertebra._sybase"` to `expected_exts` in `test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Debug build | `make dev-ext EXT=sybase` | `vertebra._sybase` imports with `GIL_USED is False` |
| Companion tests | `test_optional_driver_wheels.py -k companion` | Pass with `sybase` in `COMPANION_PACKAGES` |
| Makefile assertions | `test_bench_infrastructure.py -k "makefile or db_conformance_missing_engine"` | `vertebra._sybase` in `expected_exts`; usage prefix unchanged |
| Targets defined | `make -n sybase-test sybase-wheel-check` | Both targets expand |

## Verification

```bash
make dev-ext EXT=sybase
uv run --no-sync python -c "import vertebra._sybase as s; assert s.GIL_USED is False"
make -n sybase-test sybase-wheel-check >/dev/null
uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py -k "makefile or db_conformance_missing_engine" -q --tb=short
uv run --no-sync pytest src/py/tests/unit/db/test_optional_driver_wheels.py -k "companion" -q --tb=short
```

## Acceptance Criteria

- [ ] `build_ci_wheels.py` lists `sybase` in both tuples.
- [ ] Every Makefile extension list includes `vertebra._sybase`; `sybase-test` and `sybase-wheel-check` exist. `make sybase-wheel-check` itself runs at `/flow:finish`.

[^wheel-builder]: `tools/scripts/build_ci_wheels.py` — Companion package tuple and standalone wheel checks.
[^makefile]: `Makefile` — dev, dev-ext, stubtest, lint, mssql-test, and mssql-wheel-check targets.
[^bench-infra-tests]: `src/py/tests/unit/test_bench_infrastructure.py` — Makefile lint `expected_exts` and `db-conformance` usage assertions.
