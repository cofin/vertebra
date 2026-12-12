---
type: Task
id: "perf-headroom:ch02:t04"
chapter_id: ch02-duckdb-statement-reuse
title: Set the statement cache capacity per pool
description: Store a statement cache capacity on DuckDBInner, apply a default of 256 to every worker connection at open, add a setter, and make a capacity of 0 take exactly today's conn.prepare path on every execution path.
status: stable
state: pending
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch02:t03"]
read_set:
  - src/rs/vertebra-duckdb/src/inner.rs
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
files:
  - src/rs/vertebra-duckdb/src/inner.rs
tests:
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_cache_at_capacity
estimated_loc: 100
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
    title: "Capacity contract and the capacity-0 row of the invalidation rules"
  - id: open
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::open
    title: "Pool open that builds every worker connection"
  - id: worker
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::WorkerSlot
    title: "Worker connection lock"
  - id: duckdb-rs
    resource: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
    title: "Connection::set_prepared_statement_cache_capacity; capacity 0 inserts then evicts"
tags: [duckdb, prepared-statements]
---

# Set the statement cache capacity per pool

## Goal

Every worker connection caches up to 256 statements by default, and a pool can change that. With capacity `0`, no path calls `prepare_cached`: every statement goes through `conn.prepare`, exactly as before this chapter.[^chapter]

## Changes

1. Add `pub const DEFAULT_STATEMENT_CACHE_CAPACITY: usize = 256;` and a `statement_cache_capacity: AtomicUsize` field on `DuckDBInner`, set to the constant in `open`.
2. In `open`, call `set_prepared_statement_cache_capacity(DEFAULT_STATEMENT_CACHE_CAPACITY)` on each connection before building its `WorkerSlot`.[^open][^duckdb-rs]
3. Add `pub fn set_statement_cache_capacity(&self, capacity: usize)`: store `capacity`, then for each worker lock its connection and call `set_prepared_statement_cache_capacity(capacity)` on it when the connection is still open.[^worker]
4. Add a private `fn prepared_reuse(&self, facts: &StatementFacts) -> bool` that returns `facts.reuse_prepared && self.statement_cache_capacity.load(Ordering::Relaxed) > 0`. Replace `facts.reuse_prepared` with it in the five entry points; `execute_sql` and `execute_many_sql` keep their `&& facts.mutating && !facts.returns_rows`.
5. In the ch02:t11 test helper `make_uncached_pool`, replace the per-worker loop with `pool.set_statement_cache_capacity(0)`, so the reference pool of `test_cache_off_parity` takes exactly the `conn.prepare` path.
6. Add the test below, then run the Verification block and the chapter check.

Capacity does not change the epoch rules: a cache-clearing text still increases the epoch at capacity 0, and flushing an empty cache does nothing.

## Test

`test_statement_cache_at_capacity`: `make_pool(1)`, `set_statement_cache_capacity(2)`. Create `c(id INTEGER, v INTEGER)` with three rows. Run `SELECT v FROM c WHERE id = ?`, `SELECT count(*) FROM c`, and `SELECT max(v) FROM c` in turn, three rounds. Insert one row with `INSERT INTO c VALUES (?, ?)` between rounds two and three. Then `set_statement_cache_capacity(0)`, assert `prepared_reuse(&pool.statement_facts("SELECT count(*) FROM c"))` is `false`, and run round four, then the insert again and a fifth round.

Every result equals the value computed from the table at that moment.

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo test -p vertebra-duckdb -q)
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Then run the chapter check.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
[^open]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::open
[^worker]: repo:src/rs/vertebra-duckdb/src/inner.rs::WorkerSlot
[^duckdb-rs]: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
