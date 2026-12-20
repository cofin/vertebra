---
type: Task
id: "ch02:t07"
chapter_id: ch02-xdist-isolation-and-runners
title: "Unify Makefile engine test rule and parallel py-test/CI runners"
description: "Mirror CI 2-stage parallel execution in Makefile py-test, upgrade CI integration Stage 2 to -n auto, and collapse 12 uneven engine targets plus 3 new engines into one metadata-driven %-test rule."
status: stable
state: completed
priority: high
verification_strategy: static_validation
worksheet_format: compact
depends_on:
  - "ch02:t01"
  - "ch02:t02"
  - "ch02:t03"
  - "ch02:t04"
  - "ch02:t05"
  - "ch02:t06"
read_set:
  - Makefile
  - .github/workflows/ci.yml
files:
  - Makefile
  - .github/workflows/ci.yml
tests:
  - src/py/tests/unit/test_makefile_engine_targets.py
estimated_loc: 210
plan_revision: 3
plan_commit: f9db7db3
commit: b540c764
last_verified_at: "2026-12-20T01:16:00Z"
last_verified_commit: b540c764
verification_evidence: "ruff check/format, mypy clean, pytest test_makefile_engine_targets.py 23 passed, gmake -n py-test + 15 engine targets verified"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: makefile
    resource: repo:Makefile
    title: "Local py-test and 12 duplicated per-engine test targets"
  - id: ci-yml
    resource: repo:.github/workflows/ci.yml
    title: "CI canary-python and test-python-matrix 2-stage test steps"
tags:
  - makefile
  - ci
  - pytest
  - xdist
  - runners
---

# ch02:t07 — Unify Makefile engine test rule and parallel py-test/CI runners

## Objective & Scope Boundary

Mirror `.github/workflows/ci.yml` (`canary-python` and `test-python-matrix` 2-stage pytest steps)[^ci-yml] in `Makefile::py-test`[^makefile] with full `-n auto --dist loadscope` across both stages now that `t01`–`t06` have removed xdist blockers, upgrade CI's `integration/{db,extensions,embeddings}` step to `-n auto --dist loadscope`, and collapse the 12 copy-pasted `<engine>-test` targets in `Makefile` into one metadata-driven `%-test` rule covering 15 engines (`postgres-test` fixed to run Python suites; `bigquery-test`, `spanner-test`, and `datafusion-test` added).

Out of scope: `Makefile::rs-test` `cargo nextest` auto-detection (owned by `ch03`), `coverage` / `rs-coverage` / `ts-coverage` targets (owned by `ch04`), and `Makefile::STUBTEST_MODULES` (frozen for sibling PR rebase).

## Bounded Read Manifest

- `Makefile` — inspect `EXTENSIONS`, `STUBTEST_MODULES`, `rust_test_env`, `py-test`, the 12 `<engine>-test` recipes, and the `%-wheel-check` pattern idiom[^makefile].
- `.github/workflows/ci.yml` — inspect `canary-python` and `test-python-matrix` pytest invocations[^ci-yml].

## Contracts & Edge Cases

- **`Makefile::py-test`[^makefile]**:
  - Stage 1: `uv run --no-sync pytest -n auto --dist loadscope $(PYTEST_ARGS) src/py/tests/unit src/py/tests/integration/server src/py/tests/integration/agent src/py/tests/integration/framework -q`
  - Stage 2: `uv run --no-sync pytest -n auto --dist loadscope $(PYTEST_ARGS) src/py/tests/integration/db src/py/tests/integration/extensions src/py/tests/integration/embeddings -q`
- **`.github/workflows/ci.yml`[^ci-yml]**:
  - Update `canary-python` and `test-python-matrix` to pass `-n auto --dist loadscope` when running `src/py/tests/integration/db src/py/tests/integration/extensions src/py/tests/integration/embeddings` (preserving `--cov --cov-append --cov-report=` on `canary-python`).
- **Metadata-driven `%-test` static pattern rule (`Makefile`)**:
  - `TEST_ENGINES := sqlite duckdb mysql mssql oracle postgres redis valkey databricks mongodb db2 sybase bigquery spanner datafusion`
  - `.PHONY: $(addsuffix -test,$(TEST_ENGINES))`
  - `$(addsuffix -test,$(TEST_ENGINES)): %-test:` executes:
    1. Rust tests when `$(ENGINE_RS_ARGS_$*)` is non-empty (sourcing `$(RUST_ENV)` and wrapping with `$(rust_test_env)` when `$(ENGINE_RS_PY_ENV_$*)` is `1`, e.g. `postgres`).
    2. `uv run --no-sync python -m mypy.stubtest $(ENGINE_STUB_$*)` when `$(ENGINE_STUB_$*)` is non-empty (skipped cleanly for `datafusion`).
    3. Dedicated engine Python suites (`$(ENGINE_PY_PATHS_$*)`) with `-n auto --dist loadscope -q --tb=short` (no `-k`), selecting `src/py/tests/unit/db/adapters/<dir>` and dynamic `$(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_<e>*.py)` rather than hardcoding `test_*_events.py` filenames retired in `ch04:t02`.
    4. Shared multi-engine Python suites (`$(ENGINE_PY_SHARED_$*)`) with `-k "$(ENGINE_PY_FILTER_$*)" -n auto --dist loadscope -q --tb=short` when non-empty, selecting `src/py/tests/unit/extensions/sqlspec/adapters` (covering `test_adapter_contract.py` parameterized cases) and framework queue/channel suites via directory or glob patterns (`$(wildcard src/py/tests/unit/framework/test_queue_*.py src/py/tests/unit/framework/test_channels.py)`) rather than hardcoding `test_queue_backends_and_channels.py` retired in `ch04:t03`, alongside `test_optional_driver_wheels.py`, `test_driver_conformance.py`, `test_dialects.py`, and `test_gcp_dialects.py`.
- **Engine coverage invariants**:
  - `postgres-test` runs `vertebra-postgres` Rust tests with `$(rust_test_env)`, `stubtest vertebra.db.adapters.postgres._native`, `unit/db/adapters/postgres`, `$(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_postgres*.py)`, and filtered `src/py/tests/unit/extensions/sqlspec/adapters`, `test_dialects.py`, and `test_optional_driver_wheels.py`.
  - `bigquery-test` and `spanner-test` run their Rust crate tests (`vertebra-bigquery` / `vertebra-spanner`), stubtests, DB adapter unit suites, dynamic `sqlspec/adapters/test_<e>*.py` + filtered `sqlspec/adapters`, Django backend tests, and filtered `test_gcp_dialects.py`.
  - `datafusion-test` skips Rust/stubtest cleanly and runs `unit/db/adapters/datafusion`, dynamic `$(wildcard src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion*.py)`, and filtered `src/py/tests/unit/extensions/sqlspec/adapters`.
  - `mysql-test` preserves `-p vertebra-mysql -p vertebra-db --features gcp,vertebra-mysql/test-server`; `redis-test` / `valkey-test` preserve `-p vertebra-resp -p vertebra-<e> --locked`, select queue/channel tests via `$(wildcard src/py/tests/unit/framework/test_queue_*.py src/py/tests/unit/framework/test_channels.py)`, and preserve the `and not docker` filter on shared suites.

## Test Matrix

Add `src/py/tests/unit/test_makefile_engine_targets.py` using `gmake -n` / `make -n` dry runs covering:

| Scenario | Input / Setup | Expected Outcome |
|---|---|---|
| `py-test` 2-stage parallel plan | `make -n py-test` | Emits two pytest invocations, both with `-n auto --dist loadscope`, matching Stage 1 and Stage 2 paths |
| All 15 `<engine>-test` targets | `make -n <e>-test` for each engine in `TEST_ENGINES` | Zero Make errors; every engine includes its `unit/db/adapters/` and `sqlspec/adapters` directory/glob paths without hardcoding deleted filenames |
| `postgres-test` Python fix | `make -n postgres-test` | Includes `vertebra-postgres`, `stubtest vertebra.db.adapters.postgres._native`, `unit/db/adapters/postgres`, and `sqlspec/adapters` |
| `bigquery`/`spanner`/`datafusion` targets | `make -n {bigquery,spanner,datafusion}-test` | `bigquery`/`spanner` run cargo + stubtest + Python; `datafusion` omits cargo + stubtest and runs Python suites |
| `ci.yml` parallel parity | Parse `.github/workflows/ci.yml` | Both `canary-python` and `test-python-matrix` run `integration/db` stage with `-n auto --dist loadscope` |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/test_makefile_engine_targets.py && uv run --no-sync pytest src/py/tests/unit/test_makefile_engine_targets.py -q --tb=short
```

## Acceptance Criteria

- [ ] `Makefile` `py-test` runs the 2-stage parallel split with `-n auto --dist loadscope` and respects `PYTEST_ARGS`.
- [ ] `.github/workflows/ci.yml` runs `integration/{db,extensions,embeddings}` with `-n auto --dist loadscope` in both `canary-python` and `test-python-matrix`.
- [ ] `Makefile` replaces all 12 duplicated `<engine>-test` recipes with one metadata-driven `%-test` rule covering all 15 engines.
- [ ] `test_makefile_engine_targets.py` passes cleanly.

[^makefile]: `Makefile`
[^ci-yml]: `.github/workflows/ci.yml`
