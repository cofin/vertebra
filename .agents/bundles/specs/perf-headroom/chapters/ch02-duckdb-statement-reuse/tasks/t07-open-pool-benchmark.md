---
type: Task
id: "perf-headroom:ch02:t07"
chapter_id: ch02-duckdb-statement-reuse
title: Add the DuckDB open_pool benchmark case
description: Add an open_pool case to the DuckDB adapter capture that times opening and closing a one-connection sync driver with both metadata caches off, and list it as a case without a comparator.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - tools/benchmarks/adapters/sql/duckdb.py
  - tools/benchmarks/adapters/sql/comparators.py
  - tools/benchmarks/adapters/base.py
  - src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
files:
  - tools/benchmarks/adapters/sql/duckdb.py
  - tools/benchmarks/adapters/sql/comparators.py
  - src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
tests:
  - src/py/tests/unit/tools/test_adapter_benchmarks_sql.py::test_capture_duckdb_report_runs_offline
estimated_loc: 50
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: duckdb-bench
    resource: repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report
    title: "DuckDB adapter capture"
  - id: comparatorless
    resource: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATORLESS_CASES
    title: "Cases that run without a comparator"
  - id: sample
    resource: repo:tools/benchmarks/adapters/base.py::sample_sync
    title: "Synchronous sampler"
  - id: bench-tests
    resource: repo:src/py/tests/unit/tools/test_adapter_benchmarks_sql.py::test_capture_duckdb_report_runs_offline
    title: "Offline DuckDB capture test"
tags: [duckdb, benchmarks]
---

# Add the DuckDB open_pool benchmark case

## Goal

ch02:t08 needs an open-time number before and after it changes the bootstrap. This task adds that measurement and changes no driver code.

## Changes

1. Drop `from __future__ import annotations` from `duckdb.py`, `comparators.py`, and `test_adapter_benchmarks_sql.py`; quote any annotation that then needs it. Run `uv run --no-sync mypy tools/benchmarks/adapters/sql src/py/tests/unit/tools/test_adapter_benchmarks_sql.py` and the test file before step 2.
2. In `capture_duckdb_report`, after the sync cases, build `open_cfg = msgspec.structs.replace(cfg, pool_max_size=1, parquet_metadata_cache=False, enable_http_metadata_cache=False)`, importing `msgspec`.[^duckdb-bench] Sample `lambda: SyncDuckDBDriver(open_cfg).close()` with `sample_sync`, using `iterations=max(1, iterations // 10)` and `warmup=max(0, warmup // 10)`, because one open costs milliseconds.[^sample]
3. Append it as case `open_pool`, driver `vertebra-duckdb-sync`, category `sql`, mode `sync_blocking`.
4. Add `("vertebra-duckdb-sync", "open_pool"): "No comparator driver opens a Vertebra connection pool."` to `COMPARATORLESS_CASES`.[^comparatorless]
5. In `test_capture_duckdb_report_runs_offline`, assert `("open_pool", "vertebra-duckdb-sync")` is in `by_key` with mode `sync_blocking`.[^bench-tests]

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync mypy tools/benchmarks/adapters/sql src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
uv run --no-sync pytest src/py/tests/unit/tools/test_adapter_benchmarks_sql.py -q --tb=short
```

Then run the chapter check. `check` on a fresh DuckDB capture prints `[SKIP]` for `open_pool`.

[^duckdb-bench]: repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report
[^comparatorless]: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATORLESS_CASES
[^sample]: repo:tools/benchmarks/adapters/base.py::sample_sync
[^bench-tests]: repo:src/py/tests/unit/tools/test_adapter_benchmarks_sql.py::test_capture_duckdb_report_runs_offline
