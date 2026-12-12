---
type: Research
research_id: "allocator-override-20261211"
title: "Primary-Source Audit: Allocator Override for Tokio Paths and DuckDB"
description: "The server binary already overrides the allocator; extension modules gain at most ~10% from one, and the DuckDB comparator gap comes from re-preparing every statement, not from jemalloc."
scope: architecture
status: stable
state: promoted
promoted_to: "perf-headroom"
tags: [research, allocator, performance, duckdb, pyo3]
generated:
  by: flow/0.40.0
  at: "2026-12-11T19:55:00Z"
verified:
  - by: agent:researcher
    at: "2026-12-11T19:55:00Z"
sources:
  - id: article
    resource: https://dial9-rs.github.io/blog/allocator-contention-in-a-tokio-service/
    title: "Allocator contention in a Tokio service (2026-12-03)"
  - id: hn-thread
    resource: https://news.ycombinator.com/item?id=50762611
    title: "Discussion: If you use Tokio, you should override the default allocator"
  - id: server-main
    resource: repo:src/rs/vertebra-http/src/main.rs::GLOBAL
    title: "Server binary global allocator"
  - id: workspace-cargo
    resource: repo:src/rs/Cargo.toml
    title: "Workspace mimalloc dependency"
  - id: duckdb-cargo
    resource: repo:src/rs/vertebra-duckdb/Cargo.toml
    title: "DuckDB extension dependency features"
  - id: allow-list
    resource: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
    title: "Comparator allow-list reasons"
  - id: duckdb-bench
    resource: repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report
    title: "DuckDB adapter benchmark cases"
  - id: sqlite-bench
    resource: repo:tools/benchmarks/adapters/sql/sqlite.py
    title: "SQLite adapter benchmark cases"
  - id: db-py-async
    resource: repo:src/rs/vertebra-db/src/py_async.rs
    title: "Database driver Tokio runtime"
  - id: duckdb-exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
    title: "DuckDB driver statement execution"
  - id: libduckdb-sys
    resource: https://crates.io/crates/libduckdb-sys/1.20001.0
    title: "libduckdb-sys 1.20001.0 build scripts, README, and bundled source archive"
---

# Allocator Override for Tokio Paths and DuckDB

<!-- truth: start -->
- The `vertebra-server` binary installs `mimalloc::MiMalloc` (mimalloc 3.3.2) as `#[global_allocator]`, which is the change the article recommends. No change is needed there.[^server-main][^workspace-cargo]
- The 17 PyO3 extension modules allocate through the host process allocator. Replacing the allocator for the whole process is an upper bound on what a per-extension `#[global_allocator]` can deliver, and that upper bound measures at 0% on point queries and about 10% on allocation-heavy async result sets, with 1.7x to 2.3x peak RSS under mimalloc.[^sqlite-bench][^db-py-async]
- A per-extension `#[global_allocator]` covers Rust allocations only. DuckDB's C++ allocations stay on libc `malloc`, so it cannot deliver the DuckDB improvement measured below.[^duckdb-cargo]
- A better allocator speeds `vertebra-duckdb-sync` `point_select_1` by 22% to 27%, and it speeds the `duckdb` comparator wheel by 23% to 27% even though that wheel statically links DuckDB's jemalloc. The Vertebra-to-comparator ratio stays at 1.86x to 1.89x under every allocator.[^duckdb-bench]
- Missing jemalloc does not explain the DuckDB comparator gap. The driver parses and prepares its SQL on every call, and prepare alone costs 116 to 249 us; `duckdb_query` against the same static library matches the comparator wheel.[^duckdb-exec][^allow-list]
- Reusing a prepared statement brings `SELECT 1` from 280 us to 82 us and the 1,000-row scan from 412 us to 140 us in a C probe against the driver's own DuckDB library, below the comparator's 148 us and 223 us.[^duckdb-exec]
- `libduckdb-sys` `1.20001.0` enables DuckDB's jemalloc only through `bundled-cmake`, which its README marks experimental and unavailable from crates.io; the published source archive contains no `CMakeLists.txt` and no jemalloc extension sources.[^libduckdb-sys]
- Untested: free-threaded 3.14t/3.15t with many concurrent producer and consumer threads, which is the regime where the article measures 2.5x. No free-threaded extension build existed on the measurement host.
<!-- truth: end -->

## Question

Whether Vertebra should override the default allocator on its Tokio paths as the article recommends, and whether the DuckDB extension should change allocator to close its comparator gap.

## What the Article Claims

A Tokio service on glibc 2.26 that deserializes on one thread and drops on another spends most of its time contending in `malloc` and `free`. Switching the Rust global allocator to jemalloc cuts median latency by more than half.[^article] The author's synthetic benchmark shows the three allocators within 20% of each other when allocation and free stay on one thread, and glibc about 2.5x slower with 8 or 16 producer threads feeding the same number of consumer threads. The choice of jemalloc over mimalloc is described as arbitrary, and the `glibc.malloc.tcache_count` tunable is suggested but not tested.[^article]

The discussion adds reports of memory growth under glibc that jemalloc fixes, and a claim that newer glibc releases change the mechanism the article describes. Those comments were read from a summarized portion of the page and are unverified.[^hn-thread]

## Where Vertebra Stands

| Surface | Allocator today | Tokio cross-thread traffic |
| --- | --- | --- |
| `vertebra-server` binary | mimalloc 3.3.2 without `override` | Yes; already covered |
| PyO3 extension modules | Host process allocator | Driver runtimes build results on Tokio threads and free them on the Python thread |
| DuckDB C++ engine inside `_duckdb` | libc `malloc` | DuckDB's own scheduler threads |

## Measurements

Host: x86_64, 12 cores, glibc 2.43, Python 3.12.16 with the GIL, DuckDB 2.0.1 on both sides, release extension builds. Each cell is the median of five interleaved runs of 2,000 iterations (200 warmup). `jemalloc` and `mimalloc` are whole-process `LD_PRELOAD` replacements (system jemalloc 2, mimalloc 3.3.2 built from the workspace's vendored sources); `tcache` is `GLIBC_TUNABLES=glibc.malloc.tcache_count=4096`.

### DuckDB adapter cases (median microseconds)

| Driver and case | glibc | jemalloc | mimalloc | tcache |
| --- | --- | --- | --- | --- |
| `vertebra-duckdb-sync` `point_select_1` | 320.95 | 249.22 | 232.76 | 249.17 |
| `duckdb` `point_select_1` | 171.48 | 132.20 | 125.25 | 151.40 |
| Ratio | 1.87x | 1.89x | 1.86x | 1.65x |
| `vertebra-duckdb-sync` `analytical_scan_1000` | 388.07 | 330.85 | 301.31 | 322.30 |
| `duckdb` `analytical_scan_1000` | 293.34 | 235.80 | 233.00 | 267.65 |
| `vertebra-duckdb-async` `point_select_1` | 489.01 | 416.18 | 392.89 | 421.57 |

The absolute gap is roughly constant (about 110 to 150 us on the point select, 70 to 95 us on the scan), which points to a fixed per-call cost rather than allocation volume. Over 1,200 point selects each driver issues about 200 `mmap` and 100 `munmap` calls in total, so neither build is paying for memory mapping churn.[^duckdb-bench]

The comparator's gain under preload shows that its bundled jemalloc does not serve the allocations that dominate these cases. Bundling the same jemalloc into `_duckdb` would cover no more than the comparator's does.

### Where the DuckDB per-call cost comes from (median microseconds)

A C program linked against the static DuckDB library from the driver's release build, calling the same C API sequence `duckdb-rs` uses for `Connection::prepare` followed by `Statement::query`:[^duckdb-exec]

| Statement | Parse | Prepare | Bind, execute, fetch | Total per call | Reused prepared statement | `duckdb_query` |
| --- | --- | --- | --- | --- | --- | --- |
| `SELECT ?` | 19.4 | 115.5 | 191.0 | 326 | 193.0 | n/a |
| `SELECT 1` | 17.3 | 179.1 | 83.9 | 280 | 82.2 | 164.5 |
| `SELECT sum(i) FROM range(1000) t(i)` | 48.4 | 241.8 | 121.4 | 412 | 140.2 | 302.4 |
| `SELECT v FROM t WHERE id = ?` | 45.9 | 248.9 | 310.7 | 606 | 313.2 | n/a |

The per-call totals match the driver's measured medians (318 us for `SELECT ?`, 252 us for `SELECT 1`), so the Rust and Python layers add little. A statement that returns no rows shows the same gap (`SET` takes 259 us in the driver against 97 us in the comparator). Applying the driver's session settings to the comparator leaves it at 166 us, and running both with `threads=1` leaves the gap unchanged, which rules out configuration and scheduler threads.

The driver's default session bootstrap also makes DuckDB auto-load the `parquet` and `httpfs` extensions when a connection opens, including for in-memory databases, because the statically linked build contains only `core_functions`. That is an open-time cost with a network fetch on first use; it does not change per-call time.

### SQLite adapter cases (median microseconds)

| Driver and case | glibc | jemalloc | mimalloc | tcache |
| --- | --- | --- | --- | --- |
| `vertebra-sqlite-sync` `point_select_1` | 0.73 | 0.74 | 0.74 | 0.78 |
| `vertebra-sqlite-sync` `multi_row_select_10` | 4.34 | 4.42 | 4.66 | 4.45 |
| `vertebra-sqlite-async` `point_select_1` | 26.50 | 33.50 | 24.23 | 42.09 |
| `vertebra-sqlite-async` `multi_row_select_10` | 41.23 | 40.47 | 29.14 | 63.27 |

The async cases are bimodal across runs (ranges 24 to 36 us for glibc and jemalloc on the point select), and the fastest glibc run matches mimalloc. The `tcache_count` tunable is consistently slower on the async path.[^sqlite-bench]

### Threaded allocation-heavy probe (queries per second, three runs)

Each thread owns one in-memory SQLite driver and repeatedly selects 500 rows of one integer and two text columns, so the async variant allocates about 1,000 strings per query on a Tokio thread and frees them on the Python thread.

| Mode | Threads | glibc | jemalloc | mimalloc | Peak RSS MiB (glibc / jemalloc / mimalloc) |
| --- | --- | --- | --- | --- | --- |
| async | 1 | 1654, 1656, 1709 | 1896, 1700, 1752 | 1833, 2040, 1907 | 32 / 37 / 54 |
| async | 4 | 3832, 3937, 3860 | 4221, 4213, 4412 | 4337, 4418, 4443 | 35 / 41 / 67 |
| async | 8 | 4124, 4067, 4054 | 4486, 4336, 4385 | 4572, 4586, 4485 | 37 / 48 / 85 |
| sync | 1 | 2443, 2526, 2568 | 2762, 2500, 2798 | 2853, 2843, 2745 | 32 / 34 / 49 |
| sync | 4 | 6021, 6366, 5764 | 6024, 6250, 6329 | 6916, 6649, 6371 | 33 / 36 / 58 |
| sync | 8 | 4941, 4873, 4819 | 4743, 4882, 4789 | 4449, 4483, 4717 | 34 / 39 / 68 |

Async throughput improves 8% to 13% at 4 and 8 threads. Sync throughput at 8 threads is 2% to 7% lower with either replacement.

## Conclusions

1. **Server binary:** already overrides the allocator. mimalloc matches or beats jemalloc on every case measured here, and the article treats the two as interchangeable, so there is no reason to switch.[^server-main][^article]
2. **Extension modules:** do not add `#[global_allocator]`. The whole-process upper bound is about 10% on allocation-heavy async result sets and nothing on point queries, against roughly doubled peak RSS and one allocator instance per loaded extension. Confidence: high on GIL builds with glibc 2.43; low for free-threaded builds and older glibc, which are unmeasured.
3. **DuckDB:** do not pursue bundled jemalloc. It is not buildable from crates.io, and the measurements show it would not close the gap. The gap is the per-call parse and prepare; reusing prepared statements through the `duckdb-rs` statement cache removes it. Confidence: high.[^libduckdb-sys][^duckdb-bench][^duckdb-exec]

## Follow-Ups

- Reuse prepared statements in `query_rows_on_conn` and `execute_statement_on_conn` through `Connection::prepare_cached`, with tests for schema changes between calls, multi-statement text, and DDL. Remove the two DuckDB entries from `COMPARATOR_ALLOW_LIST` once the comparator check passes.[^duckdb-exec][^allow-list]
- Decide whether the default bootstrap should issue the HTTP and Parquet cache settings only when those extensions are in use, so that opening an in-memory database loads nothing.[^duckdb-exec]
- Repeat the threaded probe on a free-threaded release build with 8 to 16 Python threads before closing the extension-module question for 3.14t/3.15t.

## Limitations

- One host, one glibc version (2.43). Wheels run against older glibc releases where the article's mechanism may be stronger.
- `LD_PRELOAD` also replaces CPython's `malloc`, so the preload results overstate what a Rust-only allocator change could achieve.
- Network drivers (PostgreSQL, MySQL, Oracle) were not measured; their round trips dominate per-call time.
- Current medians differ from the recorded 2026-11-21 table (362 us versus 256 us for the DuckDB point select), so ratios are comparable within this note only.
- The prepared-statement numbers come from a C probe, not from a modified driver; the driver-level gain is projected from them.

[^article]: `https://dial9-rs.github.io/blog/allocator-contention-in-a-tokio-service/` — Allocator contention in a Tokio service.
[^hn-thread]: `https://news.ycombinator.com/item?id=50762611` — Discussion thread; the allocator comments were read from a summarized portion of the page.
[^server-main]: `src/rs/vertebra-http/src/main.rs` — Server binary global allocator behind the `mimalloc` feature.
[^workspace-cargo]: `src/rs/Cargo.toml` — Workspace `mimalloc` dependency with `default-features = false`.
[^duckdb-cargo]: `src/rs/vertebra-duckdb/Cargo.toml` — `duckdb` dependency with `bundled` and `appender-arrow`.
[^allow-list]: `tools/benchmarks/adapters/sql/comparators.py` — Comparator allow-list reasons.
[^duckdb-bench]: `tools/benchmarks/adapters/sql/duckdb.py` — DuckDB adapter benchmark cases used for the allocator matrix.
[^sqlite-bench]: `tools/benchmarks/adapters/sql/sqlite.py` — SQLite adapter benchmark cases used for the allocator matrix.
[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Database driver Tokio runtime.
[^duckdb-exec]: `src/rs/vertebra-duckdb/src/exec.rs` — `query_rows_on_conn` and `execute_statement_on_conn` call `Connection::prepare` on every call.
[^libduckdb-sys]: `https://crates.io/crates/libduckdb-sys/1.20001.0` — `build_bundled_cmake.rs`, `build_bundled_cc.rs`, README feature notes, and the bundled source archive.
