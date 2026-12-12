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
  - "src/rs/vertebra-db/src/duckdb/mod.rs:14-66"
  - "tools/benchmarks/adapters/sql/duckdb.py:34-125"
  - "tools/benchmarks/adapters/sql/comparators.py:40-95"
  - "src/py/tests/unit/tools/test_adapter_benchmarks_sql.py:430-460"
files:
  - tools/benchmarks/adapters/sql/comparators.py
tests:
  - src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
estimated_loc: 55
plan_revision: 3
plan_commit: ac9f8e6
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

Run live DuckDB and SQLSpec-DuckDB comparator benchmarks against a release build of `vertebra-duckdb` (after `ch04:t01`, `ch04:t02`, and `ch04:t08` land `Connection::prepare_cached`, `statement_cache_size`, and 2-hop async hand-offs), and update `COMPARATOR_ALLOW_LIST` in `tools/benchmarks/adapters/sql/comparators.py` strictly according to the measured comparator check results[^bench-comparators][^duckdb-bench]. Do not modify `src/rs/vertebra-db/src/duckdb/mod.rs` here: `ch03:t12` already owns defaulting `parquet_metadata_cache`, `httpfs_connection_caching`, and `enable_http_metadata_cache` to `false` and omitting those `SET` statements when `false`, while `memory_limit_mb: usize` and `threads: usize` remain explicit configured caps.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/duckdb/mod.rs:14-66` — confirm live `DuckdbConfig` fields (`path`, `memory_limit_mb`, `threads`, `parquet_metadata_cache`, `httpfs_connection_caching`, `enable_http_metadata_cache`) after `ch03:t12`.
- `tools/benchmarks/adapters/sql/duckdb.py:34-125` — `capture_duckdb_report` (`point_select_1` running parameterized `SELECT ?` and `analytical_scan_1000`).
- `tools/benchmarks/adapters/sql/comparators.py:40-95` — `COMPARATOR_ALLOW_LIST` and `check_report_against_comparators`.
- `src/py/tests/unit/tools/test_adapter_benchmarks_sql.py:430-460` — `test_comparator_check_allows_slower_duckdb_case` and allow-list unit tests.

## Contracts & Edge Cases

- **Live release comparator check (required before editing `COMPARATOR_ALLOW_LIST`)**:
  - Build release `vertebra._duckdb` via `uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml` (serialized in this step so no concurrent `.venv` write occurs).
  - Run `capture_duckdb_report` (`--engine duckdb --dsn :memory:`) and `capture_sqlspec_report` (`--engine sqlspec --sqlspec-engine duckdb --dsn :memory:`) with `--iterations 500 --warmup 50`, then run `tools.benchmarks.adapters.sql check` on both captured reports.
- **Conditional `COMPARATOR_ALLOW_LIST` update (`tools/benchmarks/adapters/sql/comparators.py`)**:
  - Remove `"vertebra-duckdb-sync"` from `COMPARATOR_ALLOW_LIST` ONLY if every `vertebra-duckdb-sync` case (`point_select_1` and `analytical_scan_1000`) passes `check_report_against_comparators` with `median_ratio <= 1.0`.
  - Remove `"vertebra-sqlspec-duckdb-sync"` from `COMPARATOR_ALLOW_LIST` ONLY if every `vertebra-sqlspec-duckdb-sync` case passes with `median_ratio <= 1.0`.
  - Parameterized `SELECT ?` (`point_select_1`) may still exceed `1.0x` against the third-party `duckdb` wheel (`.agents/bundles/specs/clean-break-overhaul/research/performance-headroom_20261211.md:122` measured 193 us vs 155 us on cached `SELECT ?`). If so, retain the affected entry in `COMPARATOR_ALLOW_LIST` with an updated single-line measured reason citing the remaining C-API parameterized bind/execute overhead (replacing the obsolete "does not reuse prepared statements" message).
  - Record exact measured medians and ratios for `vertebra-duckdb-sync`, `duckdb`, `vertebra-sqlspec-duckdb-sync`, and `sqlspec-duckdb-sync` in `## Notes & Discoveries` (for `ch08` knowledge curation).
- **Unit test update (`src/py/tests/unit/tools/test_adapter_benchmarks_sql.py`)**:
  - Update `test_comparator_check_allows_slower_duckdb_case` (lines 442–455) to assert `status == "fail"` when `"vertebra-duckdb-sync"` is removed from `COMPARATOR_ALLOW_LIST`, or assert the updated measured reason if retained. Keep `test_allow_list_entries_are_paired_and_explained` passing.
- **Post-measurement restore**: Reinstall debug `_duckdb` via `make dev-ext EXT=duckdb` after measuring so downstream debug checks remain uniform.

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
- [ ] `"vertebra-duckdb-sync"` and `"vertebra-sqlspec-duckdb-sync"` are removed from `COMPARATOR_ALLOW_LIST` only when their live comparator checks pass (`median_ratio <= 1.0`), or updated with accurate measured reasons if parameterized `SELECT ?` remains above `1.0x`.
- [ ] `tools.benchmarks.adapters.sql check`, `test_adapter_benchmarks_sql.py`, and Ruff checks pass with zero errors.

## Notes & Discoveries

- Record live release medians (`point_select_1` and `analytical_scan_1000`) and final `COMPARATOR_ALLOW_LIST` disposition here upon execution.
