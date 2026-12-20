---
type: Task
id: "ch01:t01"
chapter_id: ch01-baseline-and-p0-safety
title: "Capture release and free-threaded benchmark baselines"
description: "Build release artifacts and record reproducible Criterion, microbenchmark, SQL/Storage/Cache adapter, and .venv-ft baselines before any code changes."
status: stable
state: completed
priority: P0
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on: []
read_set:
  - Makefile
  - tools/benchmarks/baseline.py
  - tools/benchmarks/micro.py
  - tools/benchmarks/adapters/sql/cli.py
  - tools/benchmarks/adapters/cache.py
  - tools/benchmarks/adapters/storage.py
files:
  - tools/benchmarks/baselines/pre-perf-20261219.json
  - tools/benchmarks/baselines/pre-perf-20261219/sql-sqlite.json
  - tools/benchmarks/baselines/pre-perf-20261219/sql-duckdb.json
  - tools/benchmarks/baselines/pre-perf-20261219/sql-sqlspec-sqlite.json
  - tools/benchmarks/baselines/pre-perf-20261219/storage-memory.json
  - tools/benchmarks/baselines/pre-perf-20261219/storage-local.json
  - tools/benchmarks/baselines/pre-perf-20261219/ft-summary.json
tests:
  - src/py/tests/unit/test_perf_baseline_artifacts.py
estimated_loc: 120
plan_revision: 3
plan_commit: f9db7db3
commit: 2c46f46d
last_verified_at: "2026-12-20T01:08:30Z"
last_verified_commit: 2c46f46d
verification_evidence: "baseline check PASSED, ruff check/format clean, pytest test_perf_baseline_artifacts.py 8 passed, Python 3.15t ft-summary captured"
claimed_by: null
claimed_at: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch01-spec
    resource: ../spec.md
    title: "Chapter 01 specification"
  - id: makefile-bench
    resource: repo:Makefile
    title: "Canonical build, bench-baseline, bench-micro, and bench-ft targets"
  - id: bench-baseline
    resource: repo:tools/benchmarks/baseline.py::BaselineRecord
    title: "Baseline JSON recorder and comparator"
  - id: bench-sql-cli
    resource: repo:tools/benchmarks/adapters/sql/cli.py::main
    title: "SQL and SQLSpec adapter benchmark capture CLI"
  - id: bench-storage
    resource: repo:tools/benchmarks/adapters/storage.py::main
    title: "Storage adapter benchmark capture CLI"
  - id: bench-cache
    resource: repo:tools/benchmarks/adapters/cache.py::main
    title: "Cache RESP adapter benchmark capture CLI"
tags:
  - benchmark
  - baseline
  - freethreaded
  - release
---

# Capture release and free-threaded benchmark baselines

## Objective & Scope Boundary

Capture unmodified release-mode (`make build`) and free-threaded `.venv-ft` (`3.14t`/`3.15t`) performance baselines on commit `f9db7db3` before any optimization or P0 code edits alter measurements[^ch01-spec]. Write immutable JSON artifacts under `tools/benchmarks/baselines/pre-perf-20261219*` and add a schema-validation smoke test. Do not edit production Rust, Python, or TypeScript source code in this task.

## Bounded Read Manifest

- `Makefile` — Verify `build`, `bench-baseline`, `bench-micro`, and `bench-ft` target invocations[^makefile-bench].
- `tools/benchmarks/baseline.py` — Verify `BaselineRecord` fields and output path `tools/benchmarks/baselines/<NAME>.json`[^bench-baseline].
- `tools/benchmarks/micro.py` — Verify Python hot-path microbenchmark and import-latency probes.
- `tools/benchmarks/adapters/sql/cli.py` — Verify `capture` flags (`--engine`, `--dsn`, `--sqlspec-engine`, `--output`)[^bench-sql-cli].
- `tools/benchmarks/adapters/storage.py` — Verify `capture` flags (`--backend`, `--root`, `--output`)[^bench-storage].
- `tools/benchmarks/adapters/cache.py` — Verify optional RESP capture flags (`--engine`, `--url`, `--output`)[^bench-cache].

## Contracts & Edge Cases

- **Release build prerequisite**: Run `make build` before capturing `tools/benchmarks/baselines/pre-perf-20261219.json` via `make bench-baseline NAME=pre-perf-20261219` so Criterion, `tools.benchmarks.micro`, and import timings measure release `.so` artifacts rather than debug builds[^makefile-bench][^bench-baseline].
- **Embedded adapter captures (zero external daemon requirement)**:
  - `uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlite --dsn :memory: --no-external --output tools/benchmarks/baselines/pre-perf-20261219/sql-sqlite.json`
  - `uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine duckdb --dsn :memory: --no-external --output tools/benchmarks/baselines/pre-perf-20261219/sql-duckdb.json`
  - `uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlspec --sqlspec-engine sqlite --dsn :memory: --no-external --output tools/benchmarks/baselines/pre-perf-20261219/sql-sqlspec-sqlite.json`
  - `uv run --no-sync --group bench python -m tools.benchmarks.adapters.storage capture --backend memory --no-external --output tools/benchmarks/baselines/pre-perf-20261219/storage-memory.json`
  - `uv run --no-sync --group bench python -m tools.benchmarks.adapters.storage capture --backend local --root /tmp/vtb-bench-storage --no-external --output tools/benchmarks/baselines/pre-perf-20261219/storage-local.json`
- **Conditional RESP cache capture**: If `REDIS_URL` or `VALKEY_URL` is exported and reachable, also capture `uv run --no-sync --group bench python -m tools.benchmarks.adapters.cache capture --engine <redis|valkey> --url <url> --no-external --output tools/benchmarks/baselines/pre-perf-20261219/cache-resp.json`; otherwise record `"cache_resp": "skipped_no_broker"` in `ft-summary.json`[^bench-cache].
- **Free-threaded baseline (`ft-summary.json`)**: Run `make bench-ft` (falling back to `3.14t` when `3.15t` is unavailable) and persist a structured JSON summary (`python_version`, `gil_enabled: false`, `commit`, `host`, `e2e_results`, `cache_resp_status`) to `tools/benchmarks/baselines/pre-perf-20261219/ft-summary.json`.
- **Edge cases**: Reject NaN/Inf/negative latencies or empty `criterion_ns_per_iter` / `micro_ops_per_sec` maps; never overwrite existing `tools/benchmarks/baselines/pre-refactor.json`.

## Test Matrix

| Case | Verification Target | Expected Outcome |
|---|---|---|
| Core baseline schema | `tools/benchmarks/baselines/pre-perf-20261219.json` | Decodes cleanly into `BaselineRecord`; non-empty `criterion_ns_per_iter`, `micro_ops_per_sec`, `import_ms`; all values finite and `> 0`. |
| Adapter report schemas | `sql-{sqlite,duckdb,sqlspec-sqlite}.json`, `storage-{memory,local}.json` | Every file parses via `parse_adapter_report_bytes` with at least one measured case and finite median/p99 latency. |
| Free-threaded summary | `ft-summary.json` | Valid JSON containing `commit`, `python_version`, `gil_enabled: false`, and recorded throughput metrics. |
| Self-comparison sanity | `python -m tools.benchmarks.baseline check --baseline pre-perf-20261219 --current tools/benchmarks/baselines/pre-perf-20261219.json` | Exits `0` with zero regressions. |

## Verification

```bash
uv run --no-sync python -m tools.benchmarks.baseline check --baseline pre-perf-20261219 --current tools/benchmarks/baselines/pre-perf-20261219.json
uv run --no-sync ruff check src/py/tests/unit/test_perf_baseline_artifacts.py
uv run --no-sync pytest src/py/tests/unit/test_perf_baseline_artifacts.py -q --tb=short
```

## Acceptance Criteria

- [ ] `tools/benchmarks/baselines/pre-perf-20261219.json` records release-mode Criterion, microbenchmark, and import-time baselines without modifying `pre-refactor.json`.
- [ ] Embedded SQL (`sqlite`, `duckdb`, `sqlspec`), Storage (`memory`, `local`), and `.venv-ft` baseline JSONs exist under `tools/benchmarks/baselines/pre-perf-20261219/`.
- [ ] `src/py/tests/unit/test_perf_baseline_artifacts.py` validates every recorded artifact schema and passes under `pytest -q --tb=short`.

[^ch01-spec]: `../spec.md`
[^makefile-bench]: `Makefile`
[^bench-baseline]: `tools/benchmarks/baseline.py::BaselineRecord`
[^bench-sql-cli]: `tools/benchmarks/adapters/sql/cli.py::main`
[^bench-storage]: `tools/benchmarks/adapters/storage.py::main`
[^bench-cache]: `tools/benchmarks/adapters/cache.py::main`
