---
type: Task
id: "ch03-db2:t31"
chapter_id: ch03-db2
title: "Wire Makefile targets, CI, and release workflow"
description: "Add db2-test, db2-wheel-check, stubtest and build entries, an amd64 Db2 conformance job, and release matrix and publish entries."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch03-db2:t29"
read_set:
  - "Makefile:164-198"
  - "Makefile:244-275"
  - "Makefile:339-353"
  - "Makefile:464-510"
  - ".github/workflows/ci.yml:68-82"
  - ".github/workflows/ci.yml:438-445"
  - ".github/workflows/ci.yml:740-795"
  - ".github/workflows/release.yaml:158-175"
  - ".github/workflows/release.yaml:324-398"
  - ".github/workflows/release.yaml:525-538"
  - "src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest"
  - "src/py/tests/unit/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
files:
  - Makefile
  - .github/workflows/ci.yml
  - .github/workflows/release.yaml
  - src/py/tests/unit/test_bench_infrastructure.py
tests:
  - "src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest"
  - "src/py/tests/unit/test_bench_infrastructure.py::test_db_conformance_missing_engine_exits_two"
estimated_loc: 140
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
  - id: makefile
    resource: Makefile
    title: "Build, stubtest, engine-test, and wheel-check recipes"
  - id: release-workflow
    resource: .github/workflows/release.yaml
    title: "Per-package PyPI OIDC trusted publisher matrix"
  - id: bench-infra-tests
    resource: src/py/tests/unit/test_bench_infrastructure.py
    title: "Makefile lint expected_exts and db-conformance usage assertions"
tags:
  - db2
  - ci
  - release
---

# Wire `Makefile` targets, CI, and release workflow

## Objective & Scope Boundary

Add `vertebra-db2` to `Makefile`, `.github/workflows/ci.yml`, and `.github/workflows/release.yaml` [^makefile] [^release-workflow]. Keep the Databricks and MongoDB entries from earlier chapters. Line ranges are approximate after `ch01-databricks` and `ch02-mongodb`; locate the `oracle` entries in each block.

## Bounded Read Manifest

- `Makefile:164-198`, `244-275`, `339-353`, `464-510`
- `.github/workflows/ci.yml:68-82`, `438-445`, `740-795`
- `.github/workflows/release.yaml:158-175`, `324-398`, `525-538`
- `src/py/tests/unit/test_bench_infrastructure.py::test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest` and `::test_db_conformance_missing_engine_exits_two` [^bench-infra-tests]

## Contracts & Edge Cases

- `Makefile`: `--exclude vertebra-db2` on non-extension `cargo build` lines in `dev` and `build`, matching `maturin develop -m src/rs/vertebra-db2/Cargo.toml` lines, `db2` in the `dev-ext` help list, `db2` in the `db-conformance` `ENGINE is required:` usage list (append it at the end of the list, because `test_db_conformance_missing_engine_exits_two` asserts the literal prefix `duckdb, mysql, mariadb, mssql, oracle`), and `vertebra._db2` in every `find_spec` plus `mypy.stubtest` check.
- `test_bench_infrastructure.py`: add `"vertebra._db2"` to `expected_exts` in `test_makefile_lint_targets_enforce_no_sync_type_gates_and_fail_loud_stubtest`.
- `db2-test`: `cargo test -p vertebra-db2 --locked --quiet`, `mypy.stubtest vertebra._db2`, and `pytest src/py/tests/unit/db/test_db2_*.py`.
- `db2-wheel-check`: `PYTHONPATH="src/py:." uv run --no-sync python tools/scripts/verify_db2_wheel.py`.
- `ci.yml`: `'src/rs/vertebra-db2/**'` in `db_code`, `vertebra._db2` in stubtest lines, and a `conformance-db2` job modeled on `conformance-oracle` (`ubuntu-latest`, `amd64`, full-CI label, `main` push, nightly) running `make db-conformance ENGINE=db2 VERSION=12.1`, joined to the summary `needs:` with the same `if:` pattern.
- `release.yaml`: matrix row `{ name: db2, path: src/rs/vertebra-db2, module: vertebra._db2, exports: "SyncDb2Client AsyncDb2Client SyncDb2Pool AsyncDb2Pool" }`, sdist loop, smoke install and import map, the `vertebra-core[...]` extras check, and the OIDC upload matrix. Follow the root spec PyPI First-Release Bootstrap section before the first tag.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| YAML | Both workflows | `yaml.safe_load` succeeds. |
| Dry runs | `make -n db2-test`, `make -n db2-wheel-check` | Recipes print. |
| Makefile assertions | `test_bench_infrastructure.py -k "makefile or db_conformance_missing_engine"` | `vertebra._db2` in `expected_exts`; usage prefix unchanged. |

## Verification

```bash
uv run --no-sync python -c "import yaml, pathlib; [yaml.safe_load(pathlib.Path(p).read_text()) for p in ('.github/workflows/ci.yml', '.github/workflows/release.yaml')]"
make -n db2-test >/dev/null && make -n db2-wheel-check >/dev/null
uv run --no-sync pytest src/py/tests/unit/test_bench_infrastructure.py -k "makefile or db_conformance_missing_engine" -q --tb=short
```

`make db2-wheel-check` runs at `/flow:finish`.

## Acceptance Criteria

- `make db2-test` and `make db2-wheel-check` match the oracle conventions.
- CI stubtests `vertebra._db2` on every run and gates `conformance-db2` to `amd64` full runs.
- The release workflow builds, smoke-tests, and publishes `vertebra-db2`.

[^makefile]: `Makefile` — Build, stubtest, engine-test, and wheel-check recipes.
[^release-workflow]: `.github/workflows/release.yaml` — Per-package PyPI OIDC trusted publisher matrix.
[^bench-infra-tests]: `src/py/tests/unit/test_bench_infrastructure.py` — Makefile lint `expected_exts` and `db-conformance` usage assertions.
