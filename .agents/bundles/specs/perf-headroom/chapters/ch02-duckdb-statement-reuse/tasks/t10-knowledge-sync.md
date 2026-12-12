---
type: Task
id: "perf-headroom:ch02:t10"
chapter_id: ch02-duckdb-statement-reuse
title: Record DuckDB statement reuse in the knowledge chapters
description: Update the DuckDB adapter result rows, the statement facts bullet, a new statement reuse bullet, the comparator allow-list bullets, and the comparator-less case list with the outcome of this chapter.
status: stable
state: pending
priority: P3
verification_strategy: doc_sync
worksheet_format: compact
depends_on: ["perf-headroom:ch02:t09"]
read_set:
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
  - tools/benchmarks/adapters/sql/comparators.py
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
files:
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
  - .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
tests: []
estimated_loc: 30
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
    title: "Contracts this chapter ships"
  - id: limitations
    resource: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
    title: "Adapter results table and DuckDB execution bullets"
  - id: benchmarks
    resource: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
    title: "Comparator allow-list and comparator-less case bullets"
  - id: allow-list
    resource: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
    title: "Allow-list after ch02:t09"
tags: [duckdb, knowledge, benchmarks]
---

# Record DuckDB statement reuse in the knowledge chapters

## Goal

Both knowledge chapters state the DuckDB driver's current behaviour, describe the mechanism, and name the benchmark cases. Per-call latencies come from the commit bodies of ch02:t03, ch02:t08, and ch02:t09 and go only into rows and sentences that already carry latencies.[^chapter] No results table, throughput figure, or measurements section is added.

ch01:t01 and ch01:t03 edit `benchmarks-and-free-threaded.md` earlier in the stack; this task rebases on that text. This chapter is the first in the stack to edit `database-driver-limitations.md`.

## Changes

In `database-driver-limitations.md`:[^limitations]

1. `## Adapter Results Against Third-Party Drivers`: replace the Vertebra and comparator medians in the `DuckDB sync point_select_1` and `SQLSpec DuckDB sync point_select_1` rows with the ch02:t09 medians. Set Status to `at or ahead` or `allowed`. Set the gap cause to `—`, or to the reason kept in `COMPARATOR_ALLOW_LIST`.
2. Below the table, add one sentence giving the date of the ch02:t09 rounds and stating that the two DuckDB rows use five rounds of 1,000 iterations (100 warmup).
3. Add `open_pool` with its ch02:t08 median to the sentence that lists comparator-less timings.
4. In `## DuckDB Execution, Cursors & Secrets`, replace the last sentence of the `Statement Facts Cache` bullet with: "Arrow entry points use the same facts."
5. After that bullet, add a `Prepared Statement Reuse` bullet stating:
   - which texts are cached: single statements with no surrounding whitespace that start with `SELECT`, `WITH`, `VALUES`, `FROM`, `INSERT`, `UPDATE`, or `DELETE`, and on the execute entry points only mutating text that returns no rows;
   - the 256-statement default capacity per connection, `statement_cache_size`, and that `0` turns reuse off;
   - that a statement returns to the cache only after a successful run whose result has at most 256 rows and under 64 KiB;
   - that clearing is the default: every text that is not cached clears every connection's cache unless it is a single `SELECT`, `WITH` query, `FROM`, or `VALUES` statement, and every savepoint replay, `ROLLBACK`, failed `COMMIT`, and Arrow bulk load clears it too, through a pool epoch increased under the worker's connection lock;
   - that `test_cache_off_parity` in `vertebra-duckdb` compares a cached pool with a cache-off pool across every known state-changing statement kind;
   - which two bootstrap `SET` statements workers skip, and that `httpfs_connection_caching` always runs.

In `benchmarks-and-free-threaded.md`:[^benchmarks]

1. Set the `COMPARATOR_ALLOW_LIST` driver count to the number of entries left in `comparators.py`.[^allow-list]
2. Delete the bullet of each removed DuckDB entry, or replace its text with the kept reason.
3. Add `("vertebra-duckdb-sync", "open_pool")` to the `COMPARATORLESS_CASES` sentence.
4. Leave the sentence stating that no throughput figures are recorded outside `tools/benchmarks/results/` unchanged.

If ch02:t03 or ch02:t08 reverted its change, the matching bullet states the measured result and that the driver behaves as before.

## Verification

```bash
flow okf validate
grep -n "Arrow entry points still scan\|seven user-approved" .agents/bundles/knowledge/domains/data/database-driver-limitations.md .agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
```

The `grep` prints nothing unless seven allow-list entries remain.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
[^limitations]: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
[^benchmarks]: repo:.agents/bundles/knowledge/testing/benchmarks-and-free-threaded.md
[^allow-list]: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
