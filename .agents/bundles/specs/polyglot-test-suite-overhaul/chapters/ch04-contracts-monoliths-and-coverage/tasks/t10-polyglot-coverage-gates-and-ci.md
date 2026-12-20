---
type: Task
id: "ch04:t10"
chapter_id: ch04-contracts-monoliths-and-coverage
title: "Enable polyglot line/branch coverage thresholds, Makefile targets, and CI gates"
description: "Configure Python branch/parallel coverage with ratcheted fail_under, add check_coverage_thresholds.py, add make rs-coverage and make ts-coverage, and enforce gates in CI."
status: stable
state: completed
priority: high
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch03:t06"
  - "ch04:t02"
  - "ch04:t03"
  - "ch04:t04"
  - "ch04:t05"
  - "ch04:t06"
  - "ch04:t07"
  - "ch04:t08"
  - "ch04:t09"
read_set:
  - pyproject.toml
  - Makefile
  - .github/workflows/ci.yml
  - src/ts/vertebra-client/package.json
  - src/ts/vertebra-client/vitest.config.ts
  - tools/benchmarks/sqlspec_micro.py
files:
  - pyproject.toml
  - Makefile
  - .github/workflows/ci.yml
  - tools/scripts/check_coverage_thresholds.py
  - src/py/tests/unit/testing/test_coverage_thresholds.py
tests:
  - src/py/tests/unit/testing/test_coverage_thresholds.py
estimated_loc: 320
plan_revision: 3
plan_commit: f9db7db3
commit: 1116d931
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: ch04-spec
    resource: ../spec.md
    title: "Chapter 04 specification"
  - id: test-audit
    resource: ../../../research/polyglot-test-suite-overhaul_20261219.md
    title: "Polyglot test suite overhaul primary-source audit"
  - id: pyproject-cov
    resource: repo:pyproject.toml
    title: "Python pytest and coverage configuration"
  - id: makefile
    resource: repo:Makefile
    title: "Workspace coverage, clean, and test targets"
  - id: ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "CI matrix, coverage, and benchmark workflows"
  - id: ts-pkg
    resource: repo:src/ts/vertebra-client/package.json
    title: "TypeScript client Vitest coverage script"
tags:
  - coverage
  - ci
  - makefile
  - pytest
  - rust
  - vitest
---

# ch04:t10 — Enable polyglot line/branch coverage thresholds, Makefile targets, and CI gates

## Objective & Scope Boundary

Wire end-to-end polyglot line and branch coverage enforcement (`C4-R9`) across `pyproject.toml`, `Makefile`, `tools/scripts/check_coverage_thresholds.py`, and `.github/workflows/ci.yml` after `ch03:t06` and all consolidation and blind-spot closure tasks (`ch04:t02`–`ch04:t09`) have landed[^ch04-spec][^test-audit]. Keep this task focused on coverage config, threshold enforcement, `make rs-coverage`, `make ts-coverage`, and CI wiring; do not modify OKF docs (`ch04:t11`).

## Bounded Read Manifest

- `pyproject.toml` — `[tool.pytest.ini_options]`, `[tool.coverage.run]`, `[tool.coverage.report]`, and `[tool.mypy]`/`[tool.pyright]` sections[^pyproject-cov].
- `Makefile` — `clean`, `ts-test`, `rust_test_env`, `rs-test`, unified `%-test` engine paths, and `coverage` recipes[^makefile].
- `.github/workflows/ci.yml` — Main Python, Rust, and TS CI jobs and canary coverage collection[^ci-yml].
- `src/ts/vertebra-client/package.json` and `vitest.config.ts` — `test:coverage` command from `ch04:t06`[^ts-pkg].
- `tools/benchmarks/sqlspec_micro.py` — SQLSpec microbenchmark CLI from `ch04:t09`.

## Contracts & Edge Cases

Follow the **Coverage Threshold Gate Contract** in Chapter 04 `spec.md` Section 2[^ch04-spec]:

- **`pyproject.toml::[tool.coverage.run]` & `[tool.coverage.report]`**: Set `branch = true` and `parallel = true` under `[tool.coverage.run]`; set `fail_under = 80`, `show_missing = true`, and `skip_covered = true` under `[tool.coverage.report]` (combined line+branch floor paired with exact line/branch checks in `check_coverage_thresholds.py`)[^pyproject-cov].
- **`tools/scripts/check_coverage_thresholds.py`**: Parse Python `coverage.json` enforcing global line `>= 85%`, global branch `>= 75%`, and `>= 90%` on `src/py/vertebra/extensions/sqlspec/driver/` and `src/py/vertebra/extensions/sqlspec/native.py`; parse Rust `lcov.info` enforcing per-crate line thresholds (configurable via CLI flags) and reporting missing files cleanly with exit `1`.
- **`Makefile`**:
  - Update `coverage` to clear stale `.coverage*`, run `pytest`, execute `uv run --no-sync coverage combine`, emit `coverage.xml`, `coverage.json`, and `htmlcov/`, and invoke `tools/scripts/check_coverage_thresholds.py`[^makefile].
  - Add `rs-coverage` using `$(rust_test_env)` and `cargo llvm-cov --manifest-path src/rs/Cargo.toml --workspace --features tls,http3,compression,gcp,vertebra-mysql/test-server --lcov --output-path lcov.info` plus threshold summary (fail loudly with an actionable install message if `cargo-llvm-cov` is absent locally).
  - Add `ts-coverage` running `bun run test:coverage` with the same `NODE_OPTIONS` `--localstorage-file` isolation as `ts-test`.
  - Update `clean` to remove `.coverage.*`, `lcov.info`, and `src/ts/vertebra-client/coverage`.
  - Verify `Makefile` has zero lingering references to retired `test_queue_backends_and_channels.py` or `test_*_events.py` filenames (covered by `ch02:t07`'s directory/glob `%-test` patterns).
- **`.github/workflows/ci.yml`**:
  - Enforce Python branch coverage and `check_coverage_thresholds.py` on the main Python CI matrix (not only an un-gated 3.14 canary)[^ci-yml].
  - Add `make ts-coverage` enforcement to the TS CI job, `make rs-coverage` LCOV generation/threshold step to the Rust CI job (installing `taiki-e/install-action` `cargo-llvm-cov`), and `python -m tools.benchmarks.sqlspec_micro --check` to the Python verification job.

## Test Matrix

| Check | Fixture / Command | Expected Outcome |
|---|---|---|
| Python threshold gate pass | `test_coverage_thresholds.py` with synthetic passing `coverage.json` | Exits `0`, reports global line/branch and strict SQLSpec percentages |
| Python threshold gate fail | `test_coverage_thresholds.py` with branch `< 75%` or `sqlspec/driver/` `< 90%` | Exits `1`, names failing metric/path on stderr |
| Rust LCOV parser pass/fail | `test_coverage_thresholds.py` with synthetic `lcov.info` per crate | Enforces crate-level floor and fails loudly on malformed/empty LCOV |
| `make ts-coverage` | Real execution in `src/ts/vertebra-client` | Exits `0` with `lines >= 85%`, `branches >= 80%` |
| CI workflow syntax | `python -c "import yaml; yaml.safe_load(open('.github/workflows/ci.yml'))"` | Valid YAML with no duplicate job/step keys |

## Verification

```bash
uv run --no-sync ruff check tools/scripts/check_coverage_thresholds.py src/py/tests/unit/testing/test_coverage_thresholds.py \
  && uv run --no-sync mypy tools/scripts/check_coverage_thresholds.py src/py/tests/unit/testing/test_coverage_thresholds.py \
  && uv run --no-sync pytest src/py/tests/unit/testing/test_coverage_thresholds.py -q --tb=short \
  && uv run --no-sync python -c 'import tomllib, yaml; cfg = tomllib.load(open("pyproject.toml", "rb"))["tool"]["coverage"]; assert cfg["run"]["branch"] is True and cfg["run"]["parallel"] is True; yaml.safe_load(open(".github/workflows/ci.yml"))' \
  && make -n coverage rs-coverage ts-coverage >/dev/null \
  && make ts-coverage
```

## Acceptance Criteria

- `pyproject.toml` sets `branch = true`, `parallel = true`, and ratcheted `fail_under`, verified by `tomllib`.
- `tools/scripts/check_coverage_thresholds.py` passes strict `mypy`, `pyright`, `ruff`, and `test_coverage_thresholds.py` across positive and negative paths.
- `make coverage`, `make rs-coverage`, and `make ts-coverage` targets work cleanly (`make ts-coverage` verified end-to-end; `make coverage` verified against the unit+integration suite during chapter finish).
- `.github/workflows/ci.yml` parses cleanly and enforces Python main-matrix branch coverage, Rust `rs-coverage`, TypeScript `ts-coverage`, and `sqlspec_micro --check`.

[^ch04-spec]: `../spec.md`
[^test-audit]: `../../../research/polyglot-test-suite-overhaul_20261219.md`
[^pyproject-cov]: `pyproject.toml`
[^makefile]: `Makefile`
[^ci-yml]: `.github/workflows/ci.yml`
[^ts-pkg]: `src/ts/vertebra-client/package.json`
