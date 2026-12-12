---
type: Task
id: "perf-headroom:ch02:t09"
chapter_id: ch02-duckdb-statement-reuse
title: Decide the two DuckDB comparator allow-list entries
description: Run five release rounds of the DuckDB and SQLSpec DuckDB captures with the comparator check, then remove each DuckDB allow-list entry unless its point_select_1 five-round median ratio is above 1.0, in which case it keeps one fixed measured reason.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd_with_bench
worksheet_format: compact
depends_on: ["perf-headroom:ch02:t08"]
read_set:
  - tools/benchmarks/adapters/sql/comparators.py
  - tools/benchmarks/adapters/sql/duckdb.py
  - tools/benchmarks/adapters/sql/sqlspec.py
  - src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
files:
  - tools/benchmarks/adapters/sql/comparators.py
  - src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
tests:
  - src/py/tests/unit/tools/test_adapter_benchmarks_sql.py::test_comparator_check_allows_slower_duckdb_case
estimated_loc: 30
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
    title: "Allow-list decision contract and measurement procedure"
  - id: allow-list
    resource: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
    title: "Per-driver allow-list"
  - id: check
    resource: repo:tools/benchmarks/adapters/sql/comparators.py::check_report_against_comparators
    title: "Median ratio check at max_median_ratio 1.0 and the PASS, ALLOW, FAIL, SKIP, and MISSING tags"
  - id: allow-test
    resource: repo:src/py/tests/unit/tools/test_adapter_benchmarks_sql.py::test_comparator_check_allows_slower_duckdb_case
    title: "Allow-list behaviour test keyed on the DuckDB entry"
tags: [duckdb, benchmarks, comparators]
---

# Decide the two DuckDB comparator allow-list entries

## Goal

`vertebra-duckdb-sync` and `vertebra-sqlspec-duckdb-sync` each leave `COMPARATOR_ALLOW_LIST`, or keep a reason the measurement supports.[^allow-list] Their current reason, that the driver does not reuse prepared statements, stops being true after ch02:t03.

## Precondition

Both entries in `COMPARATOR_ALLOW_LIST` read exactly: "Each call re-parses and re-prepares its SQL; the driver does not reuse prepared statements."[^allow-list] If either reads otherwise, mark this task `blocked` and report the text found; do not measure.

## Measurement

In ch01's environment with every ch02 change built in release, run five rounds. Apply ch01's Quiet-Host Rule before each round.[^chapter]

```bash
source .tmp/bench-env.sh
T=.tmp/bench/ch02-t09; mkdir -p "$T"
for r in 1 2 3 4 5; do
  uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine duckdb --dsn :memory: --iterations 1000 --warmup 100 --output "$T/r$r-duckdb.json"
  uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlspec --sqlspec-engine duckdb --dsn :memory: --iterations 1000 --warmup 100 --output "$T/r$r-sqlspec.json"
  uv run --no-sync python -m tools.benchmarks.adapters.sql check --report "$T/r$r-duckdb.json" --report "$T/r$r-sqlspec.json" > "$T/r$r-check.txt" || true
done
for d in vertebra-duckdb-sync vertebra-sqlspec-duckdb-sync; do
  echo "$d failing: $(cat "$T"/r*-check.txt | grep -F "($d" | grep -v '^\[PASS\]' | grep -vc '^\[SKIP\]')"
  echo "$d passing: $(cat "$T"/r*-check.txt | grep -F "($d" | grep -c '^\[PASS\]')"
done
```

`check` compares medians at a ratio of `1.0`.[^check] A driver passes when, in all five rounds, every compared case prints `[PASS]`: its failing count is `0` and its passing count is five times its number of compared cases. `[SKIP]` lines, such as `open_pool`, are ignored. `[ALLOW]`, `[FAIL]`, and `[MISSING]` lines count as failures; `[ALLOW]` appears because the entry is still listed while measuring.

## Decision

| Outcome per driver | Change |
| --- | --- |
| Passes | Delete its `COMPARATOR_ALLOW_LIST` entry. For `vertebra-duckdb-sync`, also delete `test_comparator_check_allows_slower_duckdb_case`.[^allow-test] |
| Fails only `point_select_1`, in any round, and the median of its five rounds' ratios is at or below `1.0` | Same as Passes. |
| Fails only `point_select_1`, in any round, and the median of its five rounds' ratios is above `1.0` | Keep the entry with: "Cause not isolated; point_select_1 measured <ratio>x <comparator>." `<ratio>` is that median to three decimals; `<comparator>` is `the duckdb wheel` for `vertebra-duckdb-sync` and `sqlspec-duckdb-sync` for `vertebra-sqlspec-duckdb-sync`. |
| Any other failure | Keep the entry unchanged, mark this task `blocked`, and report the failing cases with their five-round ratios. |

Each round's ratio is the `median_ratio` that `check` prints for the case.[^check] The kept reason names no cause: the duckdb wheel also re-plans `SELECT ?` on every call, so re-planning does not explain a gap.

## Verification

```bash
source .tmp/bench-env.sh
uv run --no-sync pytest src/py/tests/unit/tools/test_adapter_benchmarks_sql.py -q --tb=short
```

Then run the chapter check. The commit body lists each driver's case medians, the comparator medians, the five-round ratios, and the decision.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
[^allow-list]: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
[^check]: repo:tools/benchmarks/adapters/sql/comparators.py::check_report_against_comparators
[^allow-test]: repo:src/py/tests/unit/tools/test_adapter_benchmarks_sql.py::test_comparator_check_allows_slower_duckdb_case
