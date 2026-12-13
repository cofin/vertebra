---
type: Task
id: "ch04:t03"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Verify live DuckDB comparator benchmark and update COMPARATOR_ALLOW_LIST"
description: "Run live release DuckDB and SQLSpec-DuckDB comparator benchmarks after prepare_cached lands and remove or update DuckDB entries in COMPARATOR_ALLOW_LIST based on measured pass/fail outcomes."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04:t08"
read_set:
  - "src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig"
  - "tools/benchmarks/adapters/sql/duckdb.py:34-152"
  - "tools/benchmarks/adapters/sql/sqlspec.py:107-160"
  - "tools/benchmarks/adapters/sql/comparators.py:21-100"
  - "tools/benchmarks/adapters/sql/cli.py:158-224"
  - "src/py/tests/unit/tools/test_adapter_benchmarks_sql.py:427-455"
files:
  - tools/benchmarks/adapters/sql/comparators.py
tests:
  - src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
estimated_loc: 55
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 62bd06bd
sources:
  - id: bench-comparators
    resource: "repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST"
    title: "SQL benchmark comparator allow-list"
  - id: duckdb-bench
    resource: "repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report"
    title: "DuckDB adapter benchmark capture"
tags:
  - duckdb
  - benchmarks
  - comparators
---

# ch04:t03 — Verify Live DuckDB Comparator Benchmark and Update `COMPARATOR_ALLOW_LIST`

## Objective & Scope Boundary

`COMPARATOR_ALLOW_LIST` in `tools/benchmarks/adapters/sql/comparators.py` excuses `"vertebra-duckdb-sync"` and `"vertebra-sqlspec-duckdb-sync"` because the driver re-prepares each statement[^bench-comparators]. After `ch04:t01`, `ch04:t02`, and `ch04:t08` land statement reuse, this task runs the live DuckDB and SQLSpec-DuckDB comparator captures against a release build of `vertebra._duckdb` and updates those two entries to match the measured result[^duckdb-bench].

Out of scope: `src/rs/vertebra-db/src/duckdb/mod.rs` (`ch03:t12` owns the DuckDB bootstrap defaults) and every other allow-list entry.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig` — `DuckdbConfig` fields (`path`, `memory_limit_mb`, `threads`, `parquet_metadata_cache`, `httpfs_connection_caching`, `enable_http_metadata_cache`) and `bootstrap_statements` as `ch03:t12` leaves them (read only).
- `tools/benchmarks/adapters/sql/duckdb.py:34-152` — `capture_duckdb_report`: `point_select_1` (parameterized `SELECT ?`) and `analytical_scan_1000` for `vertebra-duckdb-sync` and the `duckdb` comparator.
- `tools/benchmarks/adapters/sql/sqlspec.py:107-160` — `capture_sqlspec_report` and its `vertebra-sqlspec-duckdb-sync` / `sqlspec-duckdb-sync` cases.
- `tools/benchmarks/adapters/sql/comparators.py:21-100` — `COMPARATOR_PAIRS`, `COMPARATOR_ALLOW_LIST` (lines 49-63), and `check_report_against_comparators`.
- `tools/benchmarks/adapters/sql/cli.py:158-224` — `capture` flags (`--engine`, `--dsn`, `--sqlspec-engine`, `--iterations`, `--warmup`, `--output`) and `check --report` (repeatable).
- `src/py/tests/unit/tools/test_adapter_benchmarks_sql.py:427-455` — `test_comparator_check_allows_listed_driver_with_reason` and `test_comparator_check_allows_slower_duckdb_case`.

## Contracts & Edge Cases

- **Live release comparator check (runs before any edit to `COMPARATOR_ALLOW_LIST`)**:
  - Build release `vertebra._duckdb` with `uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml`. This task runs alone in its step, so no other worker writes `.venv`.
  - Capture `--engine duckdb --dsn :memory:` and `--engine sqlspec --sqlspec-engine duckdb --dsn :memory:` with `--iterations 500 --warmup 50`, then run `tools.benchmarks.adapters.sql check` on both reports. The `duckdb` and `sqlspec` comparator wheels come from the `bench` dependency group and the `sqlspec` extra.
- **`COMPARATOR_ALLOW_LIST` update, decided per entry by the `check` outcomes**:
  - Every `vertebra-duckdb-sync` case (`point_select_1`, `analytical_scan_1000`) has `median_ratio <= 1.0`: delete the `"vertebra-duckdb-sync"` entry.
  - Every `vertebra-sqlspec-duckdb-sync` case has `median_ratio <= 1.0`: delete the `"vertebra-sqlspec-duckdb-sync"` entry.
  - Keep an exception only for a measured gap. Use the measured query in the reason. SQLSpec uses SELECT 1 and the direct driver uses SELECT ?.
  - Record the measured medians and ratios for `vertebra-duckdb-sync`, `duckdb`, `vertebra-sqlspec-duckdb-sync`, and `sqlspec-duckdb-sync` under `## Notes & Discoveries

Release medians in µs over 500 iterations after 50 warmups on arm64 macOS. DuckDB SELECT ? takes 116.708 versus 89.3125 (1.307). The 1,000-row analytical scan takes 77.7085 versus 175.0205 (0.444). SQLSpec DuckDB SELECT 1 takes 38.542 versus 219.125 (0.176). The SQLSpec exception is removed. The parameterized direct case retains its exception.
