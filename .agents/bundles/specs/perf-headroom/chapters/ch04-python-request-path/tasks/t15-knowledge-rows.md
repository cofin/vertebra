---
type: Task
id: "perf-headroom:ch04:t15"
chapter_id: ch04-python-request-path
title: Knowledge chapters record the new paths and cases
description: Record the plain-type guards, the type memo, the query fast path, compression backend resolution, the middleware trims, the DI fast constructor, and the mount resolution stash in the hot-path chapter, and the new micro cases and the corrected sample count in the benchmark chapter.
status: stable
state: pending
priority: P2
verification_strategy: docs_only
worksheet_format: compact
depends_on: ["perf-headroom:ch04:t04", "perf-headroom:ch04:t05", "perf-headroom:ch04:t07", "perf-headroom:ch04:t09", "perf-headroom:ch04:t10", "perf-headroom:ch04:t11", "perf-headroom:ch04:t13", "perf-headroom:ch04:t14"]
read_set:
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - tools/benchmarks/micro.py
files:
  - .agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests: []
estimated_loc: 90
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: hot-path
    resource: repo:.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
    title: "Hot-path pattern chapter"
  - id: bench-chapter
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Benchmark chapter"
  - id: micro
    resource: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
    title: "Registered micro cases"
tags: [knowledge, benchmarks, docs]
---

# ch04:t15 — Knowledge Chapters Record the New Paths and Cases

## Objective & Scope Boundary

The two knowledge chapters describe the request path as this chapter leaves it [^hot-path] [^bench-chapter].
They describe mechanisms and name the benchmark case for each; numbers stay in the task commit bodies.
Only shipped changes are described as mechanisms. A change the keep rule restored is not described.

## Bounded Read Manifest

- `.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md` — truth block, frontmatter `sources`, and sections 2 and 3, as ch09:t19 left them. ch09:t19 edits this file earlier in the stack; this task rebases on its text.
- `.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` — truth block, the `make bench-micro` row in section 1, the bullet that states the micro sample count, and the sentence that says no throughput figures are recorded outside `tools/benchmarks/results/`. ch01:t01, ch01:t03, ch02:t10, ch06:t13, ch07:t12, and ch12:t01 edit this file earlier in the stack; this task rebases on their text.
- `tools/benchmarks/micro.py::run_all_micro_benchmarks` [^micro].
- The commit bodies of ch04:t04 to ch04:t14 for which changes stayed.

## Contracts & Edge Cases

1. In the hot-path chapter, add a section on plain JSON results: exact `dict` and `list` guards, the memo's admission rule and cap, and its lock-free reads. Add short entries for the query fast path, compression backend resolution on the first eligible response, the middleware trims, `DIContext._compiled` with `_ScopePlan`, and the mount resolution stash. Each entry names its micro case. Add a `sources` entry and footnote for each new source file cited.
2. In the benchmark chapter, list the fourteen new case names and set the micro sample count, in both places it appears, to the number of `benchmark_*` functions registered in `run_all_micro_benchmarks`. ch07:t12 leaves the count at 19, in the truth bullet ("tracks 19 hot-path samples") and the `make bench-micro` row ("19 Python hot-path microbenchmarks"). Replace 19 with the registry count, 33 when ch07:t01 and t01 to t03 have landed as planned. Count with `awk '/    benchmarks = \(/{f=1;next} f&&/^    \)/{exit} f' tools/benchmarks/micro.py | grep -c "benchmark_"` rather than trusting this number; if it prints something other than 33, use that number in both places and in the checks below.
3. No results table, no before or after figures, and no throughput figure go into either chapter. The sentence about throughput figures in the benchmark chapter stays as it is.
4. Keep both truth blocks at 40 lines or fewer, write in present tense, and keep each footnote matched to a `sources` id.

## Test Matrix

| Check | Command |
| --- | --- |
| Bundle conformance | `flow okf validate` reports no error or warning for either file |
| No stale count | `rg -n "19 hot-path samples|19 Python hot-path" .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` has no hits |
| New count present | `rg -n "33 hot-path samples|33 Python hot-path" .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md` finds exactly two lines, the truth bullet and the `make bench-micro` row |
| Count matches the registry | The `awk` count from step 2 prints 33 |
| No figures added | `git diff -- .agents/bundles/knowledge/` adds no line containing `ns`, `µs`, or `req/s` next to a number |

## Verification

```bash
flow okf validate
awk '/    benchmarks = \(/{f=1;next} f&&/^    \)/{exit} f' tools/benchmarks/micro.py | grep -c "benchmark_"
rg -n "19 hot-path samples|19 Python hot-path" .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
rg -n "33 hot-path samples|33 Python hot-path" .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
```

The `awk` count prints 33, the first `rg` finds nothing, and the second finds exactly two lines.

## Acceptance Criteria

- Both chapters validate, the sample count matches the registry, and each change from this chapter that stayed is described with its case name.
- Neither chapter gains a results table or a measured figure.

[^hot-path]: repo:.agents/bundles/knowledge/patterns/python/hot-path-and-async-dispatch.md
[^bench-chapter]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
[^micro]: repo:tools/benchmarks/micro.py::run_all_micro_benchmarks
