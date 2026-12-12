---
type: Task
id: "perf-headroom:ch03:t03"
chapter_id: ch03-storage-local-fastpath
title: Add an opt-in storage head benchmark case
description: Give the storage adapter capture an opt-in head case for the sync and async Vertebra drivers, behind a new --head flag, and record its before number for the calling-thread read change.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch03:t02"]
read_set:
  - tools/benchmarks/adapters/storage.py
  - tools/benchmarks/adapters/base.py
  - src/py/tests/unit/tools/test_adapter_benchmarks_storage.py
  - .agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
files:
  - tools/benchmarks/adapters/storage.py
  - src/py/tests/unit/tools/test_adapter_benchmarks_storage.py
tests:
  - src/py/tests/unit/tools/test_adapter_benchmarks_storage.py
estimated_loc: 70
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: storage-bench
    resource: repo:tools/benchmarks/adapters/storage.py::capture_storage_report
    title: "Storage capture cases and CLI"
  - id: compare
    resource: repo:tools/benchmarks/adapters/base.py::compare_adapter_reports
    title: "Explicit driver comparison fails on an unmatched case"
  - id: ch01
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Storage capture flags and the ch03 head case"
tags: [benchmarks, storage]
---

# ch03:t03 — Opt-In Storage Head Benchmark Case

## Objective & Scope Boundary

No benchmark covers `head` today, and R3.3 changes it. This task adds `head_<label>` cases for `vertebra-storage-sync` and `vertebra-storage-async`, off by default, and records their numbers before ch03:t05.[^storage-bench] ch01 leaves this case to ch03.[^ch01]

Comparator drivers stay as they are. Default reports keep exactly today's cases.

## Bounded Read Manifest

- `tools/benchmarks/adapters/storage.py` — `capture_storage_report` (the per-size loop and its `include_range_read` blocks) and `main` (the `capture` parser and call).
- `tools/benchmarks/adapters/base.py` — `compare_adapter_reports`. An explicit `--candidate-driver` comparison raises on a case the baseline driver lacks, which is why the case is opt-in.[^compare]
- `src/py/tests/unit/tools/test_adapter_benchmarks_storage.py` — `test_capture_storage_report_memory_runs_offline` and `test_capture_storage_report_local_runs_offline`.

## Contracts & Edge Cases

- Annotation rule first: drop `from __future__ import annotations` from both files, quote any annotation that needs it, and run Mypy and the test file before the feature change.
- `capture_storage_report` gains a keyword `include_head: bool = False`, after `include_range_read`.
- When it is true, each size adds `head_<label>` for the sync driver (`partial(sync_store.head, key)`, `driver_mode="sync_blocking"`) right after the sync range case. The async driver adds it (`partial(async_store.head, key)`, `driver_mode="async_native"`) right after the async range case.
- `_run_external_comparators` does not receive the flag.
- The `capture` subcommand gains `--head` (`action="store_true"`, help `Add head_<size> cases for the Vertebra drivers.`) and passes `include_head=args.head`.

## Test Matrix

| Test | Assertion |
| --- | --- |
| Existing memory and local capture tests | Pass unchanged, proving the default case set and count stay the same |
| `test_capture_storage_report_head_cases_are_opt_in` (new) | A local capture at `4kib` with `include_head=True`, `include_external=False`, 3 iterations: each Vertebra driver reports `{"put_4kib", "get_4kib", "range_read_4kib", "head_4kib"}`, with the expected `driver_mode` and positive `ops_per_sec` |

## Verification

Run from the worktree root, in ch01's release environment (chapter spec, Environment):

```bash
source .tmp/bench-env.sh
uv run --no-sync ruff check tools/benchmarks/adapters/storage.py src/py/tests/unit/tools/test_adapter_benchmarks_storage.py
uv run --no-sync mypy tools/benchmarks/adapters/storage.py src/py/tests/unit/tools/test_adapter_benchmarks_storage.py
uv run --no-sync pytest src/py/tests/unit/tools/test_adapter_benchmarks_storage.py -q --tb=short
```

Before number: after `source .tmp/bench-env.sh` and under ch01's Quiet-Host Rule, run five rounds of the chapter's local capture with `--head` and `--output .tmp/bench/ch03-t03/r$r-local.json`, launched with `"$PYO3_PYTHON" -m tools.benchmarks.adapters.storage`. Aggregate `head_4kib` and `head_1mib` for both Vertebra drivers with ch01's Aggregation Rule, and put the medians and spreads in the commit body.

## Acceptance Criteria

- Default captures produce the same case names as before.
- With `--head`, both Vertebra drivers report `head_4kib` and `head_1mib` on a local capture.
- The commit body holds the five-round `head` medians and spreads.

[^storage-bench]: repo:tools/benchmarks/adapters/storage.py::capture_storage_report — per-size sync and async cases and the `capture` CLI.
[^compare]: repo:tools/benchmarks/adapters/base.py::compare_adapter_reports — raises `Missing comparison pair` for an unmatched case in explicit driver mode.
[^ch01]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md — Non-Goals assign the storage `head` case to ch03.
