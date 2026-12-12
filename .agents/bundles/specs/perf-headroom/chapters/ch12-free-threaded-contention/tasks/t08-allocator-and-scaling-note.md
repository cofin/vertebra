---
type: Task
id: "perf-headroom:ch12:t08"
chapter_id: ch12-free-threaded-contention
title: Allocator contention and worker scaling note
description: Measure allocator contention for the extension modules on the free-threaded build at eight and sixteen threads against a preloaded jemalloc, profile where one-to-four-worker scaling is lost, and record both in the research note.
status: stable
state: pending
priority: P3
verification_strategy: documentation_validation
worksheet_format: compact
depends_on: ["perf-headroom:ch12:t07"]
read_set:
  - .agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
  - .agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
  - .agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
  - tools/benchmarks/adapters/sql/sqlite.py
  - tools/benchmarks/targets.py
files:
  - .agents/bundles/specs/perf-headroom/research/free-threaded-contention.md
tests: []
estimated_loc: 140
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: allocator
    resource: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
    title: "Threaded probe method and the GIL-build upper bound"
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Stored one-to-four-worker scaling"
  - id: sqlite-bench
    resource: repo:tools/benchmarks/adapters/sql/sqlite.py::capture_sqlite_report
    title: "SQLite driver construction used by the probe"
  - id: targets
    resource: repo:tools/benchmarks/targets.py::ALL_TARGETS
    title: "Embedded, shared-memory, and free-threaded four-worker targets"
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
    title: "Environments and Quiet-Host Rule"
tags: [free-threading, allocator, scaling, research]
---

# ch12:t08 — Allocator Contention and Worker Scaling Note

## Objective & Scope Boundary

R12.3. Two open questions get measured answers in the research note. This task changes no code, and nothing in this chapter acts on its findings; they feed a later plan.

1. **Allocator.** On GIL builds a whole-process allocator replacement gains at most about 10% on allocation-heavy async result sets. Free-threaded builds with many threads were never measured.[^allocator]
2. **Scaling.** Stored results show `hello` rising 1.2x in shared-memory mode and 1.6x embedded from one worker to four, which points at the front end or the load generator.[^headroom]

## Bounded Read Manifest

- `research/allocator-override_20261211.md` — the threaded allocation-heavy probe, its table, and its limitations.
- `research/performance-headroom_20261211.md` — `Where the Headroom Is`.
- `tools/benchmarks/adapters/sql/sqlite.py` — how `SyncSQLiteDriver`, `AsyncSQLiteDriver`, and `SQLiteConfig` are built.[^sqlite-bench]
- `tools/benchmarks/targets.py` — `vtb-embedded-native-4w`, `vtb-shm-native-4w`, `vtb-ft-native-4w`.[^targets]
- Chapter spec — `Environments` and `Quiet-Host Rule`.[^chapter]
- The note's `Baseline` and `Scaling` sections from t02, and the outcome sections of t03, t04, t06, and t07.

## Contracts & Edge Cases

### Allocator Probe

The probe mirrors the allocator note's threaded probe: each thread owns one in-memory SQLite driver and selects 500 rows of one integer and two text columns. It lives at `$AB/t08/ft_alloc_probe.py`, outside the tracked tree, and the note quotes it in full.

```python
import asyncio
import sys
import threading
import time

from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver

DURATION = 10.0
QUERY = (
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 500) "
    "SELECT x, printf('name-%05d', x), printf('payload-%032d', x) FROM c"
)


def sync_worker(counts, slot, barrier):
    with SyncSQLiteDriver(SQLiteConfig(database=":memory:")) as driver:
        driver.select(QUERY)
        barrier.wait()
        end = time.perf_counter() + DURATION
        done = 0
        while time.perf_counter() < end:
            driver.select(QUERY)
            done += 1
        counts[slot] = done


async def async_loop(barrier):
    async with AsyncSQLiteDriver(SQLiteConfig(database=":memory:")) as driver:
        await driver.select(QUERY)
        barrier.wait()
        end = time.perf_counter() + DURATION
        done = 0
        while time.perf_counter() < end:
            await driver.select(QUERY)
            done += 1
        return done


def async_worker(counts, slot, barrier):
    counts[slot] = asyncio.run(async_loop(barrier))


def main():
    mode, threads = sys.argv[1], int(sys.argv[2])
    if sys._is_gil_enabled():
        raise SystemExit("GIL is enabled")
    target = sync_worker if mode == "sync" else async_worker
    counts = [0] * threads
    barrier = threading.Barrier(threads)
    workers = [threading.Thread(target=target, args=(counts, i, barrier)) for i in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    print(f"{mode} threads={threads} qps={sum(counts) / DURATION:.0f}")


main()
```

Matrix: three runs, modes `sync` and `async`, threads 1, 4, 8, and 16, allocators interleaved within each cell. Each invocation runs under the Quiet-Host Rule. Sixteen threads exceed the host's 12 hardware threads on purpose: that is the contended regime the question asks about.

```bash
source .tmp/bench-env.sh
AB=.tmp/ch12; mkdir -p "$AB/t08"
JEMALLOC=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2
for run in 1 2 3; do for mode in sync async; do for threads in 1 4 8 16; do
  /usr/bin/time -f "glibc maxrss_kb=%M" .venv-ft/bin/python "$AB/t08/ft_alloc_probe.py" "$mode" "$threads" >> "$AB/t08/alloc.txt" 2>&1
  LD_PRELOAD="$JEMALLOC" /usr/bin/time -f "jemalloc maxrss_kb=%M" .venv-ft/bin/python "$AB/t08/ft_alloc_probe.py" "$mode" "$threads" >> "$AB/t08/alloc.txt" 2>&1
done; done; done
```

The preload replaces CPython's allocator too, so the result is an upper bound on any extension-only change.

The note's `Allocator Contention` section records a table of the three QPS values and peak RSS per cell, and the jemalloc-to-glibc median ratio. It concludes with one of two statements:

- **Reopen** the extension-module allocator question when the ratio is 1.10 or more at 8 or 16 threads in either mode.
- **The GIL-build verdict holds** on free-threaded builds otherwise.

Either statement also gives the peak RSS ratio at 16 threads.

### Scaling Profile

Throughput ratios come from the t02 baseline. This task adds CPU attribution for the three four-worker targets: `vtb-embedded-native-4w`, `vtb-shm-native-4w`, and `vtb-ft-native-4w`, on `hello`.

For each target, under the Quiet-Host Rule, with `export FT_PYTHON=3.15t` for the free-threaded one:

```bash
source .tmp/bench-env.sh; AB=.tmp/ch12
"$PYO3_PYTHON" -m tools.benchmarks run -t <target> -s hello -d 20 -w 3 -c 128 -o "$AB/t08/<target>.jsonl" &
sleep 8
pidstat -u -t 1 10 > "$AB/t08/<target>.pidstat.txt" &
mpstat -P ALL 1 10 > "$AB/t08/<target>.mpstat.txt"
wait
"$PYO3_PYTHON" -m tools.benchmarks run -t <target> -s hello -d 15 -w 3 -c 256 -o "$AB/t08/<target>-c256.jsonl"
```

When `sysctl -n kernel.perf_event_paranoid` reads 1 or lower, also run `perf record -F 999 -g -p "$(pgrep -d, -x vertebra-server)" -o "$AB/t08/<target>.perf" -- sleep 10` during the first run, then `perf report -i "$AB/t08/<target>.perf" --no-children --sort comm,dso --stdio`. At the host's reported 4, `perf` cannot attach; the task does not change the setting, since only the machine owner does. The attribution then rests on `pidstat` and `mpstat`, which show CPU time per thread and per core but not which functions use it, and verdict rule 3 uses only its thread-share condition.

Attribution, from `pidstat` averages grouped by process and by the thread `Command` column:

| Group | Threads |
| --- | --- |
| Load generator | Every `oha` thread |
| Front end | Server threads that accept, parse, and write HTTP, such as Tokio runtime threads |
| Dispatcher | Batcher, bridge, and shared-memory reader threads, by name |
| Workers | Threads or processes that run Python handlers |

Verdict rules, applied per target in this order:

1. **Load generator or host**: `mpstat` all-CPU idle below 5%, and `oha` uses 30% or more of busy CPU, or `-c 256` throughput is within 3% of `-c 128`.
2. **Front end**: front-end threads average 90% or more busy while worker threads have 20% or more idle.
3. **Dispatcher**: dispatcher threads average 90% or more busy, or dispatcher symbols lead the `perf` profile.
4. **Workers**: worker threads average 90% or more busy while the front end and host have headroom.

The note's `Scaling Profile` section records, per target: host idle, CPU share per group, the two concurrency results, and the one verdict. When no rule fits, it says so and lists the measured shares.

### Conclusions and Follow-Ups

The note's `Conclusions` lists the outcome of t03, t04, t06, and t07 (applied, reverted, or no site selected), the allocator statement, and the three scaling verdicts. `Follow-Ups` lists each finding a later plan could act on, such as a separate load-generator host or core set, immortal shared name strings, or the allocator question. No follow-up is planned here.

Edge cases:

- A probe run that prints `GIL is enabled` is invalid; record the import that re-enabled it and stop the allocator part.
- If `pidstat` cannot attribute threads by name, group by process only and say so.

## Test Matrix

| Check | Expected |
| --- | --- |
| `alloc.txt` | 48 `qps=` lines and 48 `maxrss_kb=` lines: 3 runs per mode, thread count, and allocator |
| Scaling files | One `pidstat`, one `mpstat`, and two result files per target |
| `flow okf validate` | No finding for the note |

## Verification

```bash
source .tmp/bench-env.sh
git status --short
flow okf validate
```

## Acceptance Criteria

- The note has `Allocator Contention`, `Scaling Profile`, `Conclusions`, and `Follow-Ups` sections that meet the rules above, and its truth block states the allocator statement and the three scaling verdicts.
- No knowledge chapter changes.
- No source file changes.

[^allocator]: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^sqlite-bench]: repo:tools/benchmarks/adapters/sql/sqlite.py::capture_sqlite_report
[^targets]: repo:tools/benchmarks/targets.py::ALL_TARGETS
[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch12-free-threaded-contention/spec.md
