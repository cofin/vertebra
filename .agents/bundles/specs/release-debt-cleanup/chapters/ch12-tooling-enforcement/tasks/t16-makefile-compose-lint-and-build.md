---
type: Task
id: "ch12-tooling-enforcement:t16"
chapter_id: ch12-tooling-enforcement
title: "Compose Makefile lint and build recipes"
description: "Replace copied extension lists, stubtest calls, and ruff path lists with variables, make lint-all compose sub-targets, normalize uv/PYTHONPATH prefixes, and fix rs-bench, bench-baseline, and bench-check."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch12-tooling-enforcement:t01"
  - "ch12-tooling-enforcement:t12"
  - "ch12-tooling-enforcement:t21"
read_set:
  - "Makefile"
  - "src/py/tests/unit/tools/test_bench_infrastructure.py"
  - "src/py/tests/unit/build/packaging/"
files:
  - "Makefile"
  - "src/py/tests/unit/tools/test_bench_infrastructure.py"
  - "src/py/tests/unit/build/packaging/"
  - "src/py/tests/unit/tools/test_bench_fixtures.py"
tests:
  - "src/py/tests/unit/tools/test_bench_infrastructure.py"
  - "src/py/tests/unit/build/packaging/"
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
state_revision: 2
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T11:30:14Z"
last_verified_commit: 90357335
last_reviewed_commit: null
verification_evidence: "GNU Make 3.81 and 4.4.1 dry-run green; 56/56 make help parity; 118 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T11:30:14Z"
commit: 90357335
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md
    title: "Scout audit: TypeScript Client, Tools, and Lint Enforcement"
  - id: makefile
    resource: Makefile
    title: "Lint, test, docs, and wheel-check targets"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec Cross-Chapter Ordering"
tags:
  - makefile
  - duplication
  - tooling
---

# Compose Makefile lint and build recipes

## Objective & Scope Boundary

The Makefile copies the 13-extension list seven times, `mypy.stubtest` twelve times, and the ruff path list six times; `lint`, `lint-py`, and `lint-all` are three copies of one recipe [^scout] [^makefile]. This task composes them. Test-target composition (`py-test`, `check`) is `t17`.

## Bounded Read Manifest

- `Makefile` targets `dev`, `build`, `stubtest`, `lint`, `lint-ts`, `lint-py`, `lint-rs`, `lint-all`, `coverage`, `rs-bench`, `bench-baseline`, `bench-check`, `postgres-bench-check`, and the engine `*-test` targets [^makefile]
- Text-pin tests that read the Makefile, at their post-ch11 paths: `unit/tools/test_bench_infrastructure.py`, `unit/build/packaging/` (split from `test_packaging_and_pgo.py`), and `unit/tools/test_bench_fixtures.py`
- `ch09-rust-drivers:t33` (PA-25), for the MySQL `test-server` feature on dev `maturin develop` lines

## Contracts & Edge Cases

- Variables: `EXTENSIONS := bundler storage mysql bigquery mssql spanner duckdb oracle postgres sqlite redis valkey`, `STUBTEST_MODULES := vertebra._vertebra $(addprefix vertebra._,$(EXTENSIONS))`, `PY_LINT_PATHS := src/py/vertebra src/py/tests tools docs/examples`, `PY_TYPE_PATHS` for the mypy list.
- `dev` and `build` loop with `$(foreach ext,$(EXTENSIONS),...)` and build `--exclude` flags from the same list.
- Per-extension maturin flags survive the loop. Define `DEV_EXT_FLAGS_mysql := --features test-server` and expand `$(DEV_EXT_FLAGS_$(ext))` in the `dev` loop, and in `dev-ext` and `mysql-test` where they call `maturin develop` for MySQL. `build` and other release recipes do not expand it. This keeps the approved PA-25 dev feature from `ch09-rust-drivers:t33`, as the root Cross-Chapter Ordering table requires [^root-spec].
- Engine `*-test` targets keep the test directories chapter 10 set (for example `src/py/tests/unit/db/adapters/duckdb/`).
- `stubtest` keeps its presence probe and becomes the single stubtest recipe. `lint-all: lint-ts lint-py stubtest lint-rs`. `lint` runs the fix steps, then `$(MAKE) stubtest` and the type checks once.
- `lint-ts` runs `bun run lint && bun run typecheck` so tests are type-checked (`t01`).
- `postgres-bench-check` drops its `ruff check`, `ruff format`, and `mypy` lines; `lint-py` covers those files.
- Benchmark harness fixes (`Makefile:699-716`):
  - `rs-bench`: include `cargo bench -p vertebra-postgres --bench postgres_native --locked` alongside the `vertebra-core` and `vertebra-http` benches.
  - `bench-baseline`: remove the duplicate `@$(MAKE) bench-micro` line (`Makefile:711-712`), because `python -m tools.benchmarks.baseline record` already invokes `run_all_micro_benchmarks()`; align default `NAME ?= pre-cleanup`.
  - `bench-check`: set default `BASELINE ?= pre-cleanup` (matching `ch01:t20`), and run `@$(MAKE) rs-bench` before `python -m tools.benchmarks.baseline check --baseline $(BASELINE)` so `bench-check` never reads stale Criterion JSON.
- Every `uv run` in a recipe uses `--no-sync`. Drop `PYTHONPATH="src/py:."` where pytest `pythonpath` config already covers it; keep it for `python tools/...` script calls that need it.
- `coverage` stops discarding `coverage xml` and `coverage html` errors: remove `>/dev/null 2>&1`. Class `behavior_change`, internal.
- `make help` still lists every target it listed after `t12`.

## Test Matrix

| Case | Input | Expected |
| --- | --- | --- |
| Dry run | `make -n lint-all lint dev build stubtest` | Exit 0; stubtest appears once in `lint-all` |
| Help | `make help` | Same target names as before |
| MySQL dev feature | `make -n dev \| grep vertebra-mysql` | The line carries `--features test-server` |
| MySQL release build | `make -n build \| grep vertebra-mysql` | No `test-server` feature |
| Stubtest copies | `grep -c "mypy.stubtest $(STUBTEST_MODULES)" Makefile` | 1; single-engine targets keep their one-module call |
| Benchmark targets | `make -n rs-bench bench-baseline bench-check` | `rs-bench` includes `postgres_native`; `bench-baseline` omits duplicate `bench-micro`; `bench-check` runs `rs-bench` and defaults to `pre-cleanup` |

## Verification

```bash
make -n lint-all lint dev build stubtest coverage rs-bench bench-baseline bench-check >/dev/null && make help >/dev/null && uv run --no-sync pytest src/py/tests/unit/tools/test_bench_infrastructure.py src/py/tests/unit/build/packaging/ -q --tb=short
```

## Acceptance Criteria

- The extension list and ruff path list each appear once.
- `lint-all` is a composition of four sub-targets.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-ts-tools-checks.md` — Scout audit: TypeScript Client, Tools, and Lint Enforcement.
[^makefile]: `Makefile` — Lint, test, docs, and wheel-check targets.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec Cross-Chapter Ordering.
