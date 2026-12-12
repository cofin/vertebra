---
type: Task
id: "perf-headroom:ch02:t11"
chapter_id: ch02-duckdb-statement-reuse
title: Pin cache-off parity across session and catalog changes
description: Add Rust tests that pin an Arrow load creating a table under a two-database search path, a rolled-back ATTACH, and a scripted differential run of every known state-changing statement kind against a pool with the statement cache off, all passing on the current prepare-every-call code.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: ["perf-headroom:ch02:t01"]
read_set:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/exec.rs
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
files:
  - src/rs/vertebra-duckdb/src/inner.rs
tests:
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_after_arrow_load_creates_table
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_after_rolled_back_attach
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_cache_off_parity
estimated_loc: 225
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
    title: "Cache invalidation rules and the differential proof for R2.2"
  - id: inner-tests
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::tests
    title: "make_pool and run helpers, and the run_err and values_in helpers from ch02:t01"
  - id: bulk
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::load_arrow_bulk
    title: "Arrow bulk load with create_if_missing"
  - id: tx
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::commit_tx
    title: "COMMIT and ROLLBACK on worker 0 and the no-active-transaction cleanup"
  - id: worker
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::WorkerSlot
    title: "Worker execute wrapper that hands the closure its connection"
  - id: duckdb-rs
    resource: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
    title: "Connection::set_prepared_statement_cache_capacity and Connection::try_clone"
tags: [duckdb, tests, prepared-statements]
---

# Pin cache-off parity across session and catalog changes

## Goal

Pin, before any statement is cached, every known way session or catalog state can change between two runs of one statement, and prove that a cached pool and a cache-off pool give the same results, error classes, and error messages step by step. `test_cache_off_parity` is the chapter's acceptance proof for R2.2. Every test passes on the current code, where both pools prepare every call; after ch02:t03 the first pool reuses statements.[^chapter]

## Helpers

Add to `inner.rs` `mod tests`, beside `run_err` and `values_in` from ch02:t01:[^inner-tests]

- `fn make_uncached_pool(max_connections: usize) -> Arc<DuckDBInner>`: `make_pool(max_connections)`, then for each worker, `workers[i].execute(&flag, |conn| { conn.set_prepared_statement_cache_capacity(0); Ok(()) })`. With capacity 0, a cached statement is evicted on return, so every run prepares fresh.[^worker][^duckdb-rs] ch02:t04 replaces the loop with `set_statement_cache_capacity(0)`.
- `fn fail_next_commit(pool: &DuckDBInner, table: &str, id: i32)`: inside `pool.workers[0].execute`, take `conn.try_clone()` and run `BEGIN TRANSACTION; INSERT INTO <table> VALUES (<id>); COMMIT` on the clone. When the pool's open transaction already inserted the same key into `<table>`, which has a primary key, the pool's next `COMMIT` fails with `Failed to commit: PRIMARY KEY or UNIQUE constraint violation` and the transaction ends; a later `ROLLBACK` reports no active transaction.[^tx]
- `fn outcome(pool: &DuckDBInner, sql: &str, params: BoundParams) -> String`: `format!("{:?}", pool.run_statement(..))`, so a result and an error compare by value, variant, and message.

## Tests

| Test | Steps | Asserts |
| --- | --- | --- |
| `test_statement_rerun_after_arrow_load_creates_table` | `make_pool(1)`. Create `t(v INTEGER)`; `ATTACH ':memory:' AS db2`; `SET search_path = 'db2.main,memory.main'`. Run `I = "INSERT INTO t VALUES (?)"` with `1`. `load_arrow_bulk("t".into(), BulkLoadSource::Rows { columns: vec!["v".into()], rows: vec![vec![DuckValue::Int(2)]] }, None, true, ..)`. Run `I` with `3`.[^bulk] | `values_in(pool, "memory.main.t")` is `[1]` and `values_in(pool, "db2.main.t")` is `[2, 3]`. |
| `test_statement_rerun_after_rolled_back_attach` | `make_pool(1)`. `BEGIN`; `ATTACH ':memory:' AS db2`; `CREATE TABLE db2.t (v INTEGER)`; run `I2 = "INSERT INTO db2.t VALUES (?)"` with `1`; `ROLLBACK`. Run `I2` with `2` through `run_err`. On a second `make_pool(1)`, run the same steps without the first `I2`, then `I2` with `2` through `run_err`. | Both errors have the same variant and `to_string()`. `SELECT count(*) FROM duckdb_databases() WHERE database_name = 'db2'` returns `0`. |
| `test_cache_off_parity` | Open `cached = make_pool(1)` and `reference = make_uncached_pool(1)`. Run the script below on both, step by step in lockstep. Every SQL step goes through `outcome`; the `load_arrow_bulk` and `fail_next_commit` steps format their results the same way. | Each step's two strings are equal; the failure message names the step. After the last step, `SELECT database_name, schema_name, table_name FROM duckdb_tables() ORDER BY ALL` matches, and so does `SELECT * FROM <database>.<schema>.<table> ORDER BY ALL` for every listed table. |

`P` is the probe pair that runs before the first state change, so both texts are cached by then: `INSERT INTO t VALUES (?)` with the step number, then `SELECT current_schema() AS s, count(*) AS n, max(v) AS m FROM t WHERE v >= ?` with `0`. Errors from `P` are compared like results.

| Row | Steps, each SQL text run on both pools |
| --- | --- |
| Setup | `CREATE SCHEMA s1`; `CREATE SCHEMA s2`; `CREATE TABLE t (v INTEGER)`, `CREATE TABLE s1.t (v INTEGER)`, `CREATE TABLE s2.t (v INTEGER)`, `CREATE TABLE k (id INTEGER PRIMARY KEY)`; `P` |
| `SET schema` | `SET schema = 's1'`; `P` |
| `SET search_path` | `SET search_path = 's2,main'`; `P` |
| `RESET schema` | `RESET schema`; `P` |
| `USE` | `USE memory.s2`; `P`; `USE memory.main` |
| `ATTACH` and `DETACH` | `ATTACH ':memory:' AS db2`; `CREATE TABLE db2.main.t (v INTEGER)`; `USE db2`; `P`; `USE memory.main`; `DETACH db2`; `P` |
| `CREATE OR REPLACE TABLE` | `CREATE OR REPLACE TABLE t (v INTEGER, w VARCHAR)`; `P` |
| `ALTER TABLE` | `ALTER TABLE t DROP COLUMN w`; `P` |
| `DROP` and `CREATE` | `DROP TABLE t`; `CREATE TABLE t (v BIGINT)`; `P` |
| Temporary shadow | `CREATE TEMP TABLE t (v INTEGER)`; `P`; `DROP TABLE temp.main.t`; `P` |
| `EXPLAIN ANALYZE SET` | `EXPLAIN ANALYZE SET schema = 's2'`; `P`; `SET schema = 'main'` |
| Multi-statement text | `pool.execute_sql("SET schema = 's1'; SELECT 1", ..)`; `P`; `SET schema = 'main'` |
| Arrow load under a two-database search path | `ATTACH ':memory:' AS db3`; `SET search_path = 'db3.main,memory.main'`; `P`; `load_arrow_bulk("t", rows [[100]], create_if_missing = true)`; `P`; `SET search_path = 'memory.main'` |
| `ROLLBACK` after `ATTACH` | `BEGIN`; `ATTACH ':memory:' AS db4`; `CREATE TABLE db4.main.t (v INTEGER)`; `INSERT INTO db4.main.t VALUES (?)` with `1`; `ROLLBACK`; `INSERT INTO db4.main.t VALUES (?)` with `2`; `P` |
| Failed `COMMIT` | `BEGIN`; `CREATE TABLE k2 (v INTEGER)`; `INSERT INTO k2 VALUES (?)` with `1`; `INSERT INTO k VALUES (?)` with `1`; `fail_next_commit(pool, "k", 1)`; `COMMIT`; `ROLLBACK`; `INSERT INTO k2 VALUES (?)` with `2`; `P` |
| Savepoint rollback across a schema switch | `BEGIN`; `SET schema = 's1'`; `P`; `SAVEPOINT a`; `SET schema = 's2'`; `P`; `ROLLBACK TO SAVEPOINT a`; `P`; `COMMIT`; `P`; `SET schema = 'main'` |

Represent the script as a slice of a small step enum (SQL text, execute-path text, probe, Arrow load, failed-commit setup) so a new row is one line. When a new state-changing statement kind is found, it gets a row here before any rule changes.

## Steps

1. Add the three helpers and the three tests.
2. Run the Verification block and confirm every test passes on the unchanged production code.
3. Run the chapter check.

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo test -p vertebra-duckdb -q -- arrow_load_creates_table rolled_back_attach cache_off_parity)
```

No production code changes, so no rebuild is needed.

## Done When

- All three tests pass on the parent commit's production code.
- No production code changes.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
[^inner-tests]: repo:src/rs/vertebra-duckdb/src/inner.rs::tests
[^bulk]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::load_arrow_bulk
[^tx]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::commit_tx
[^worker]: repo:src/rs/vertebra-duckdb/src/inner.rs::WorkerSlot
[^duckdb-rs]: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
