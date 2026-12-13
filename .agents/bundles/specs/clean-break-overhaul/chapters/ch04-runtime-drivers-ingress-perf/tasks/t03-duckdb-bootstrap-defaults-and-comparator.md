---
type: Task
id: "ch04:t03"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "Verify live DuckDB comparator benchmark and update COMPARATOR_ALLOW_LIST"
description: "Run live release DuckDB and SQLSpec-DuckDB comparator benchmarks after prepare_cached lands and remove or update DuckDB entries in COMPARATOR_ALLOW_LIST based on measured pass/fail outcomes."
worksheet_format: compact
status: stable
state: pending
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
commit: null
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
  - Any case of an entry is above `1.0`: keep that entry and set its reason to exactly `"Parameterized binds through the DuckDB C API cost more per call than the duckdb wheel; statements are reused."`. The research probe measured 193 us against 155 us for a cached `SELECT ?` (`.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md:122`).
  - Record the measured medians and ratios for `vertebra-duckdb-sync`, `duckdb`, `vertebra-sqlspec-duckdb-sync`, and `sqlspec-duckdb-sync` under `## Notes & Discoveries`; `ch08` reads them.
- **Unit test update (`src/py/tests/unit/tools/test_adapter_benchmarks_sql.py`)**:
  - `"vertebra-duckdb-sync"` deleted: rename `test_comparator_check_allows_slower_duckdb_case` (lines 442-455) to `test_comparator_check_fails_slower_duckdb_case`, assert `outcomes[0].status == "fail"`, and drop the `reason` assertion.
  - `"vertebra-duckdb-sync"` kept: the test stays as written; it reads the reason from `COMPARATOR_ALLOW_LIST`.
  - `test_allow_list_entries_are_paired_and_explained` (line 579) passes unchanged.
- **Restore the debug build**: run `make dev-ext EXT=duckdb` after measuring so later tasks test against a debug `_duckdb`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Live DuckDB & SQLSpec-DuckDB comparator check | `tools.benchmarks.adapters.sql` | `capture` + `check` exits `0` against release `_duckdb` with measured medians recorded in `## Notes & Discoveries`. |
| Comparator allow-list & unit test parity | `src/py/tests/unit/tools/test_adapter_benchmarks_sql.py` | `COMPARATOR_ALLOW_LIST` matches measured pass/fail outcomes, every remaining entry has an accurate single-line reason, and `test_adapter_benchmarks_sql.py` passes. |

## Verification

```bash
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine duckdb --dsn :memory: --iterations 500 --warmup 50 --output /tmp/vtb_duckdb_cmp.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql capture --engine sqlspec --sqlspec-engine duckdb --dsn :memory: --iterations 500 --warmup 50 --output /tmp/vtb_sqlspec_duckdb_cmp.json
uv run --no-sync --group bench python -m tools.benchmarks.adapters.sql check --report /tmp/vtb_duckdb_cmp.json --report /tmp/vtb_sqlspec_duckdb_cmp.json
rm -f /tmp/vtb_duckdb_cmp.json /tmp/vtb_sqlspec_duckdb_cmp.json
make dev-ext EXT=duckdb
uv run --no-sync pytest src/py/tests/unit/tools/test_adapter_benchmarks_sql.py -q --tb=short
uv run --no-sync ruff check tools/benchmarks/adapters/sql/comparators.py src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
```

## Acceptance Criteria

- [ ] Live release `capture_duckdb_report` and `capture_sqlspec_report` comparator checks are executed and recorded in `## Notes & Discoveries`.
- [ ] `"vertebra-duckdb-sync"` and `"vertebra-sqlspec-duckdb-sync"` are deleted from `COMPARATOR_ALLOW_LIST` when all their cases measure `median_ratio <= 1.0`, and otherwise carry the measured reason string from this worksheet.
- [ ] `tools.benchmarks.adapters.sql check`, `test_adapter_benchmarks_sql.py`, and Ruff checks pass with zero errors.

## Notes & Discoveries

- Record live release medians (`point_select_1` and `analytical_scan_1000`) and final `COMPARATOR_ALLOW_LIST` disposition here upon execution.
