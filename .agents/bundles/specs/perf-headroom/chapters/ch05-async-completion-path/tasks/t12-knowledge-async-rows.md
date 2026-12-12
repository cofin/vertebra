---
type: Task
id: "perf-headroom:ch05:t12"
chapter_id: ch05-async-completion-path
title: Knowledge rows record the results
description: The SQLite limitations chapter states the two-hand-off async path and its benchmark cases, the driver limitations table carries the new SQLite async latency, and the PyO3 dispatch chapter lists the blocking helper.
status: stable
state: pending
priority: P3
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch05:t01", "perf-headroom:ch05:t02", "perf-headroom:ch05:t03", "perf-headroom:ch05:t04", "perf-headroom:ch05:t05", "perf-headroom:ch05:t07", "perf-headroom:ch05:t08", "perf-headroom:ch05:t09", "perf-headroom:ch05:t10", "perf-headroom:ch05:t11", "perf-headroom:ch05:t13", "perf-headroom:ch05:t14"]
read_set:
  - .agents/bundles/knowledge/domains/data/sqlite-limitations.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
files:
  - .agents/bundles/knowledge/domains/data/sqlite-limitations.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
tests: []
estimated_loc: 30
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sqlite-limits
    resource: repo:.agents/bundles/knowledge/domains/data/sqlite-limitations.md
    title: "SQLite limitations chapter"
  - id: driver-limits
    resource: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
    title: "Comparator table with async rows"
  - id: ffi-dispatch
    resource: repo:.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
    title: "Database extension boundaries and spawn helper family"
tags: [documentation, sqlite, async]
---

# ch05:t12 — Knowledge Rows Record the Results

## Objective & Scope Boundary

Describe what t02 to t09 kept, in present tense.[^sqlite-limits][^driver-limits][^ffi-dispatch] Knowledge text describes the mechanism and names the benchmark case. A per-call latency goes only into a row that already carries latencies. No results table, throughput figure, or new measurements section is added, and the sentence in `knowledge/testing/benchmarks-and-free-threaded.md` about where throughput figures live is not touched. A reverted change gets one line naming its benchmark case where a reader would otherwise retry it; its numbers stay in its commit body.

## Bounded Read Manifest

- `sqlite-limitations.md` — the "Async Cursor In-Flight Rules" and "Release Benchmark Sample" bullets.
- `database-driver-limitations.md` — the comparator table rows for SQLite async `point_select_1` and, if ch02 added one, DuckDB async `point_select_1`. ch02 and ch03 edit this file earlier in the stack; this task rebases on their text and changes only the rows named here.
- `pyo3-ffi-and-batch-dispatch.md` — the bullet listing `spawn_rust_db_task_with_attr` / `_and_future` / `_and_cancel`. ch09 and ch10 edit this file later in the stack.

## Contracts & Edge Cases

- `sqlite-limitations.md`: one bullet, "Async Hand-Off", stating that async calls other than `close` run their statement on the shared blocking pool and resolve from that thread, that a call cancelled before its closure starts never runs, and that the `completion_bridge` cases `blocking_helper` and `nested_spawn_blocking` and the SQL adapter `point_select_1` case measure it. No number in this bullet. The dated "Release Benchmark Sample" bullet stays as it is.
- `database-driver-limitations.md`: update the SQLite async `point_select_1` latency, and the DuckDB async row when one exists, from the t04 and t05 commit bodies. Keep the table's column layout.
- `pyo3-ffi-and-batch-dispatch.md`: add `spawn_blocking_db_task_with_attr_and_cancel` to the helper list with one clause on when a driver uses it: a call whose work is one blocking closure that already checks for cancellation before running, which the helper skips when cancelled before it starts.
- Add a footnote for any new source file the text cites, matching each chapter's `sources:` list.
- No history wording, no `---` rules, sentences of 35 words or fewer.

## Test Matrix

| Check | Expectation |
| --- | --- |
| `flow okf validate` | No finding names the three files |
| Numbers | Each latency matches a t04 or t05 commit body |

## Verification

```bash
source .tmp/bench-env.sh
flow okf validate
```

## Acceptance Criteria

- The three files state the current path; latencies appear only in the comparator rows.
- `flow okf validate` reports nothing for them.

[^sqlite-limits]: repo:.agents/bundles/knowledge/domains/data/sqlite-limitations.md
[^driver-limits]: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
[^ffi-dispatch]: repo:.agents/bundles/knowledge/architecture/worker/pyo3-ffi-and-batch-dispatch.md
