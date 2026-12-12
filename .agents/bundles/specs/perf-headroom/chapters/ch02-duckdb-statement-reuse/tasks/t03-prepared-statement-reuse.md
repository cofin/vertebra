---
type: Task
id: "perf-headroom:ch02:t03"
chapter_id: ch02-duckdb-statement-reuse
title: Reuse prepared statements through the connection cache
description: Route cacheable single statements through Connection::prepare_cached on every execution path, return a statement to the cache only after a successful run under both the row and byte limits, keep savepoint replay uncached, and measure the change against the release baseline.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd_with_bench
worksheet_format: full
depends_on: ["perf-headroom:ch02:t02", "perf-headroom:ch02:t11"]
read_set:
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/inner.rs
  - tools/benchmarks/adapters/sql/duckdb.py
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
files:
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/inner.rs
tests:
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_with_large_result
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_execute_many_rerun_after_alter_table
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_retained_result_limits
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_execute_from_query_is_not_cached
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_cache_off_parity
estimated_loc: 245
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
    title: "Prepared statement handle, retained-result limits, execution paths, and measurement procedure"
  - id: exec-execute
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::execute_statement_on_conn
    title: "Execute path and its unreachable multiple-statement fallback"
  - id: exec-rows
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
    title: "Row query path"
  - id: exec-arrow
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_arrow_payload_on_conn
    title: "Arrow payload path and the 64 KiB inline threshold"
  - id: exec-stream
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::stream_arrow_shm_batches_on_conn
    title: "Arrow streaming path"
  - id: facts
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::StatementFacts
    title: "reuse_prepared and returns_rows facts"
  - id: savepoint
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::rollback_to_savepoint_tx
    title: "Savepoint replay"
  - id: duckdb-bench
    resource: repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report
    title: "point_select_1 and analytical_scan_1000 cases"
  - id: allocator
    resource: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
    title: "Per-phase DuckDB timings and the reused-statement probe"
  - id: duckdb-rs
    resource: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
    title: "prepare_cached, CachedStatement::discard, and retained results"
tags: [duckdb, performance, prepared-statements]
---

# Reuse prepared statements through the connection cache

## 1. Goal

Every DuckDB execution path reuses a prepared statement for repeated cacheable single statements, behind the invalidation rules from ch02:t02. Results, errors, and transactions match the tests pinned in ch02:t01 and ch02:t11, and `test_cache_off_parity` from ch02:t11 passes against the cached pool. A cached statement keeps a result only when it has at most 256 rows and under 64 KiB.[^chapter]

## 2. Context

- The four execution functions in `exec.rs` call `conn.prepare` on every call.[^exec-execute][^exec-rows][^exec-arrow][^exec-stream]
- `prepare_cached` keys by trimmed text, prepares the trimmed text on a miss, and returns a `CachedStatement` that goes back to the LRU on drop; `discard()` finalizes it instead.[^duckdb-rs]
- A returned statement keeps its last materialized result until its next run. `Statement::execute` materializes the full result even for a `SELECT`, and reports only the changed-row count.
- ch02:t02 sets `StatementFacts.reuse_prepared` only for text with no surrounding whitespace, so the cached text always equals the given text.[^facts]
- `query_arrow_payload_on_conn` inlines a result when its IPC bytes are below the literal `65_536`.[^exec-arrow]
- Each connection keeps duckdb-rs's default capacity of 16 until ch02:t04 sets the pool's capacity.

## 3. Interfaces

In `exec.rs`:

- `pub(crate) const RETAINED_RESULT_ROW_LIMIT: usize = 256;` and `pub(crate) const RETAINED_RESULT_BYTE_LIMIT: usize = 65_536;`. The inline check in `query_arrow_payload_on_conn` uses `RETAINED_RESULT_BYTE_LIMIT` in place of its literal.
- `pub(crate) fn retains_result(rows: usize, bytes: usize) -> bool`: `rows <= RETAINED_RESULT_ROW_LIMIT && bytes < RETAINED_RESULT_BYTE_LIMIT`.
- `pub(crate) fn retained_value_bytes(value: &DuckValue) -> usize`: `size_of::<DuckValue>()` plus the byte length of `Text`, `Blob`, `Geometry`, and `Enum` values, recursing into `List`, `Array`, `Struct`, `Map`, and `Union` members.
- A private `enum PreparedOnConn<'conn> { Fresh(Statement<'conn>), Cached(Option<CachedStatement<'conn>>, bool) }` with `Deref` and `DerefMut` to `Statement<'conn>`.
- `fn prepare_on_conn<'conn>(conn: &'conn Connection, sql: &str, reuse: bool) -> duckdb::Result<PreparedOnConn<'conn>>`: `conn.prepare(sql)` when `!reuse`, `conn.prepare_cached(sql)` otherwise. No fallback.
- `fn is_cached(&self) -> bool`: true for the `Cached` variant.
- `fn keep_if_small(&mut self, rows: usize, bytes: usize)` marks a cached handle for return when `retains_result(rows, bytes)`.
- `Drop` takes the `CachedStatement` and calls `discard()` unless marked.
- Under `#[cfg(test)]`, the `Cached` variant also carries the prepared text, and `Drop` appends `(text, kept)` to a `static CACHED_HANDLE_DROPS: Mutex<Vec<(Box<str>, bool)>>`. A `#[cfg(test)] pub(crate) fn cached_handle_drops(sql: &str) -> (usize, usize)` returns the kept and discarded counts for one text. Tests query texts no other test uses, so parallel tests do not disturb the counts.
- `execute_statement_on_conn`, `query_rows_on_conn`, `query_arrow_payload_on_conn`, and `stream_arrow_shm_batches_on_conn` gain a last parameter `reuse: bool`.

## 4. Steps

1. Add the constants, `retains_result`, `retained_value_bytes`, `PreparedOnConn`, and `prepare_on_conn` in `exec.rs`.
2. In each execution function, prepare through `prepare_on_conn(conn, effective_sql, reuse)`. Call `keep_if_small` only after a successful run, with the measures from the chapter's Prepared Statement Handle table:
   - `execute_statement_on_conn`: after `stmt.execute`, with `(stmt.row_count(), 0)`. Keep the `Err(duckdb::Error::MultipleStatement)` fallback on the uncached branch only.
   - `query_rows_on_conn`: after the row loop and the empty-column schema probe, with the number of rows read and the sum of `retained_value_bytes` over every value read. Sum bytes only when `stmt.is_cached()`, so a fresh handle and capacity 0 add no work to the row loop, and stop adding once the rows read exceed `RETAINED_RESULT_ROW_LIMIT`.
   - `query_arrow_payload_on_conn`: after the payload is built, with `total_rows` and `ipc_buf.len()`.
   - `stream_arrow_shm_batches_on_conn`: after every payload is built, with the total row count and the sum of the payloads' `byte_len`.
3. In `inner.rs`, pass `reuse`:
   - `execute_sql` and `execute_many_sql`: `facts.reuse_prepared && facts.mutating && !facts.returns_rows`. `sql_returns_rows` does not list `FROM`, so `facts.mutating` is what keeps a `FROM t` result, which `execute` materializes in full, out of the cache.
   - `query_sql`, `query_arrow_payload`, and `stream_arrow_shm_batches`: `facts.reuse_prepared`.
   - The savepoint replay in `rollback_to_savepoint_tx`: `false` for every op.[^savepoint]
4. Add the tests in section 5, run them and every earlier ch02 test, then run the Verification block and the chapter check.
5. Measure per section 7.

## 5. Test Matrix

| Test | Steps | Asserts |
| --- | --- | --- |
| ch02:t01, ch02:t11, and ch02:t02 tests | Run unchanged. | All pass. `test_cache_off_parity` is the acceptance proof for R2.2: its cached pool now reuses statements, and every step still matches the cache-off pool. |
| `test_statement_rerun_with_large_result` | `make_pool(1)`. Run `SELECT i FROM range(1000) t(i)` twice through `run`, then twice through `query_arrow_payload` with threshold `1_000_000`, then `SELECT 1 AS a` twice. | 1,000 rows each time, with first value `0` and last `999`. `SELECT 1` returns `[[1]]` both times. |
| `test_execute_many_rerun_after_alter_table` | `make_pool(1)`. Create `k(id INTEGER)`. `execute_many_sql("INSERT INTO k VALUES (?)", [1, 2, 3])`. Run `ALTER TABLE k ADD COLUMN w INTEGER DEFAULT 7`. Repeat with `[4, 5, 6]`. Run `DROP TABLE k`, then repeat with `[7]`. | Both first calls return `3`. Before the drop, `SELECT count(*), sum(w) FROM k` gives `6` and `42`. The last call fails with `Programming`. |
| `test_retained_result_limits` | Call `retains_result` at the boundaries. Call `retained_value_bytes` on `Blob(vec![0; 100_000])` and on `List(vec![Text("ab".into()); 3])`. Then `make_pool(1)`; create `b(id INTEGER, payload BLOB)`; insert `(1, repeat('x', 100000)::BLOB)`; run `B = "SELECT payload FROM b WHERE id = ?"` with `1` twice through `run` and twice through `query_arrow_payload` with threshold `1_000_000`. | `retains_result(256, 0)` and `retains_result(1, 65_535)` hold; `retains_result(257, 0)` and `retains_result(1, 65_536)` do not. The `Blob` measure is at least `100_000`, so its result is never retained; the `List` measure is at least `6`. Every run of `B` returns one 100,000-byte value. `cached_handle_drops(B)` is `(0, 4)`: all four handles are discarded. Two runs of `"SELECT id FROM b WHERE id = ?"` with `1` then give `(2, 0)` for that text. |
| `test_execute_from_query_is_not_cached` | `make_pool(1)`. Create `xf(v INTEGER)` and insert `1`, `2`. Run `pool.execute_sql("FROM xf", Empty, ..)` twice, then `pool.execute_sql("INSERT INTO xf VALUES (?)", [3], ..)` twice. | `cached_handle_drops("FROM xf")` is `(0, 0)`: the execute path never takes a cached handle for it. `cached_handle_drops("INSERT INTO xf VALUES (?)")` is `(2, 0)`. `xf` holds `{1, 2, 3, 3}`. |

## 6. Edge Cases

- Text ending in `;` with no inner `;` is cached under its full text, `;` included.
- The execute entry points cache only mutating text that returns no rows. `FROM xf` is not row-returning by `sql_returns_rows` but is not mutating, so it takes `conn.prepare` there; a cached handle with a byte count of `0` would otherwise keep its full result past the 64 KiB limit.
- A re-bind error on a cache hit quotes the same text as today, because cached text has no surrounding whitespace.
- An error or cancellation leaves the handle unmarked, so `Drop` discards the statement and a half-read result is never kept.

## 7. Measurement

Follow the chapter's Measurement Procedure with `T=.tmp/bench/ch02-t03`.[^chapter] Each round runs, after `source .tmp/bench-env.sh`:

```bash
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine duckdb --dsn :memory: --iterations 1000 --warmup 100 --output "$T/$side-r$r-duckdb.json"
uv run --no-sync python -m tools.benchmarks.adapters.sql capture --engine sqlspec --sqlspec-engine duckdb --dsn :memory: --iterations 1000 --warmup 100 --output "$T/$side-r$r-sqlspec.json"
```

| Case | Release baseline | Target after | Deciding |
| --- | --- | --- | --- |
| `vertebra-duckdb-sync` `point_select_1` | ch01 baseline note | about 193 us | Yes |
| `vertebra-duckdb-sync` `analytical_scan_1000` | ch01 baseline note | lower than before | Yes |
| `vertebra-duckdb-async` both cases | ch01 baseline note | lower than before | No |
| `vertebra-sqlspec-duckdb-sync` `point_select_1` | ch01 baseline note | lower than before | No |

Targets come from the C probe: `SELECT ?` drops from 326 us to 193 us with reuse.[^allocator] Case definitions live in `capture_duckdb_report`.[^duckdb-bench] The change stays only if, for both deciding cases, the median improves by more than the spread, where spread is the larger of the two sides' (maximum minus minimum) across the five rounds. Otherwise revert `exec.rs` and `inner.rs` except the tests, keep the benchmark, and record the numbers in the commit body.

## 8. Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo test -p vertebra-duckdb -q)
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Then run the chapter check.

## 9. Done When

- All ch02:t01, ch02:t11, ch02:t02, and section 5 tests pass, `test_cache_off_parity` included, and the chapter check passes.
- The commit body lists both medians, both spreads, the gain, and the keep or revert decision per deciding case.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
[^exec-execute]: repo:src/rs/vertebra-duckdb/src/exec.rs::execute_statement_on_conn
[^exec-rows]: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
[^exec-arrow]: repo:src/rs/vertebra-duckdb/src/exec.rs::query_arrow_payload_on_conn
[^exec-stream]: repo:src/rs/vertebra-duckdb/src/exec.rs::stream_arrow_shm_batches_on_conn
[^facts]: repo:src/rs/vertebra-duckdb/src/inner.rs::StatementFacts
[^savepoint]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::rollback_to_savepoint_tx
[^duckdb-bench]: repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report
[^allocator]: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
[^duckdb-rs]: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
