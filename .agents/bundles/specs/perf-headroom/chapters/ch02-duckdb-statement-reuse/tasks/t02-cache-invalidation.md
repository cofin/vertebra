---
type: Task
id: "perf-headroom:ch02:t02"
chapter_id: ch02-duckdb-statement-reuse
title: Clear every connection's statement cache when session state may change
description: Add the reuse and cache-clearing statement facts, a per-pool epoch that each worker checks under its connection lock, and the epoch increase inside the worker closure for every text that is neither cached nor a single allow-listed SELECT, WITH query, FROM, or VALUES statement, and for every savepoint replay, ROLLBACK, failed COMMIT, and Arrow bulk load; move the Arrow entry points onto the cached statement facts.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: ["perf-headroom:ch02:t11"]
read_set:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/sql.rs
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
files:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/exec.rs
tests:
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_reuse_facts
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_cache_epoch_rules
estimated_loc: 230
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
    title: "Statement facts and cache invalidation contracts"
  - id: facts
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::StatementFacts
    title: "Per-pool statement classification cache"
  - id: worker
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::WorkerSlot
    title: "Worker connection lock and execute wrapper"
  - id: run-on-pool
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::run_on_pool
    title: "Worker selection and closure execution"
  - id: savepoint
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::rollback_to_savepoint_tx
    title: "Savepoint rollback that replays the journal inside one worker closure"
  - id: tx
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::rollback_tx
    title: "ROLLBACK and COMMIT closures on worker 0"
  - id: bulk
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::load_arrow_bulk
    title: "Arrow bulk load closure that may run CREATE TABLE IF NOT EXISTS"
  - id: read-only
    resource: repo:src/rs/vertebra-duckdb/src/sql.rs::is_read_only_sql
    title: "First-keyword read-only classifier"
  - id: mutating
    resource: repo:src/rs/vertebra-duckdb/src/sql.rs::is_mutating_sql
    title: "Mutating classifier that scans a WITH query for DML"
  - id: keyword
    resource: repo:src/rs/vertebra-duckdb/src/sql.rs::leading_sql_keyword
    title: "Leading keyword scanner that skips whitespace, comments, quoted text, and punctuation"
  - id: exec-arrow
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_arrow_payload_on_conn
    title: "Arrow payload path that normalizes named SQL on every call"
  - id: exec-stream
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::stream_arrow_shm_batches_on_conn
    title: "Arrow streaming path that normalizes named SQL on every call"
  - id: duckdb-rs
    resource: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
    title: "Connection::flush_prepared_statement_cache"
tags: [duckdb, prepared-statements, correctness]
---

# Clear every connection's statement cache when session state may change

## 1. Goal

Before any statement is cached, the pool clears every connection's statement cache, under the worker's connection lock, after every text it cannot prove leaves session state alone. The default is to clear: a text avoids clearing only by being reusable or by matching the read-only allow-list. This task caches nothing, so behaviour stays the same and every ch02:t01 and ch02:t11 test still passes. ch02:t03 then turns caching on behind these rules.[^chapter]

## 2. Context

- `is_read_only_sql` looks only at the first keyword, so `SELECT 1; SET schema = 's2'` and `EXPLAIN ANALYZE SET schema = 's2'` count as read-only; both change the schema.[^read-only]
- `load_arrow_bulk` with `create_if_missing` runs `CREATE TABLE IF NOT EXISTS` in its closure. Under `search_path = 'db2.main,memory.main'` that creates `db2.main.t` beside `memory.main.t`, and a cached `INSERT INTO t VALUES (?)` reads no table, so it would keep writing to `memory.main.t`.[^bulk]
- `rollback_tx` and `commit_tx` run `ROLLBACK` and `COMMIT` in `workers[0].execute` closures. A rolled-back `ATTACH` leaves a cached insert into the detached database raising a binder error where a fresh prepare raises a catalog error. A failed `COMMIT` also ends the transaction.[^tx]
- `rollback_to_savepoint_tx` replays every journaled op, `SET` included, inside one `workers[0].execute` closure.[^savepoint]
- `run_on_pool` returns after the worker releases its connection lock. An epoch increase after it returns lets another thread run a stale plan on that worker first.[^run-on-pool]
- `query_arrow_payload` and `stream_arrow_shm_batches` call `is_mutating_sql` and `is_read_only_sql` on every call, and their `exec.rs` functions call `normalize_named_sql` on every call, instead of using `StatementFacts`.[^facts][^exec-arrow][^exec-stream]

## 3. Interfaces

In `inner.rs`:

- `StatementFacts.reuse_prepared: bool` and `StatementFacts.clears_prepared_statements: bool`, set in `StatementFacts::scan` exactly as the chapter's Statement Facts contract states. Both read the leading keyword through `leading_sql_keyword`, the scanner `is_read_only_sql` and `is_mutating_sql` use, so leading whitespace, `--` and `/* */` comments, and an opening `(` are skipped the same way everywhere.[^keyword][^mutating]
- `DuckDBInner.statement_cache_epoch: Arc<AtomicU64>`, starting at `0`.
- `WorkerSlot.cache_epoch: Arc<AtomicU64>`, a clone of the pool's epoch passed to `WorkerSlot::spawn`, and `WorkerSlot.seen_cache_epoch: AtomicU64`, starting at `0`.
- A private `fn advance_epoch(epoch: Option<&AtomicU64>)` that calls `fetch_add(1, Ordering::Release)` when given `Some`.

In `exec.rs`:

- `query_arrow_payload_on_conn` and `stream_arrow_shm_batches_on_conn` gain `named_sql: &str` after `sql` and use it for `BoundParams::Named`, as `execute_statement_on_conn` already does. They stop calling `normalize_named_sql`, and its import goes if nothing else uses it.

## 4. Steps

1. Add both facts to `StatementFacts::scan`.
2. Add the epoch fields. `open` creates the pool's epoch before building the workers and passes a clone to each `WorkerSlot::spawn`.
3. In `WorkerSlot::execute`, after taking the connection lock and passing the second cancel check, and before setting `busy` and calling `f(conn)`: load `cache_epoch` with `Ordering::Acquire`; when it differs from `seen_cache_epoch`, call `conn.flush_prepared_statement_cache()` and store the loaded value in `seen_cache_epoch`.[^worker][^duckdb-rs]
4. In `execute_sql`, `execute_many_sql`, and `query_sql`, build `let epoch = facts.clears_prepared_statements.then(|| Arc::clone(&self.statement_cache_epoch));` and move it into the closure passed to `run_on_pool`. Inside the closure, bind the statement function's result, call `advance_epoch(epoch.as_deref())`, then return the result. In `execute_many_sql` the increase follows the whole parameter loop, including its early return on cancellation, so bind the loop's result first.
5. Change `query_arrow_payload` and `stream_arrow_shm_batches` to take `read_only`, `mutating`, `named_sql`, and `clears_prepared_statements` from `self.statement_facts(&sql)`, pass `&named_sql` to their `exec.rs` functions, and increase the epoch inside their closures as in step 4.
6. In `rollback_to_savepoint_tx`, clone the pool's epoch into the closure. Move the closure's current body into an inner block or closure that yields its `Result`, call `advance_epoch(Some(&epoch))` after it, whether it returned `Ok` or `Err`, and return its result.
7. In `load_arrow_bulk`, clone the pool's epoch into the closure and call `advance_epoch` after `load_arrow_on_conn` returns, on every call and whether it returned `Ok` or `Err`.[^bulk]
8. In `rollback_tx`, clone the pool's epoch into the closure and call `advance_epoch` after `ROLLBACK` returns, whether `Ok` or `Err`. In `commit_tx`, do the same only when `COMMIT` returns `Err`. `begin_tx` and a successful `COMMIT` increase nothing.[^tx]
9. Add the tests in section 5, run them and the ch02:t01 and ch02:t11 tests, then run the Verification block and the chapter check.

## 5. Test Matrix

| Test | Steps | Asserts |
| --- | --- | --- |
| ch02:t01 and ch02:t11 tests | Run unchanged. | All pass. |
| `test_statement_reuse_facts` | Call `StatementFacts::scan` on each text in the table below. | Each `(reuse_prepared, clears_prepared_statements)` pair matches. |
| `test_statement_cache_epoch_rules` | `make_pool(1)`; create `t(id INTEGER PRIMARY KEY)` and schema `s1`. Read `e0 = pool.statement_cache_epoch.load(Ordering::Acquire)`. Group one: run `SELECT ?`, `INSERT INTO t VALUES (?)` with `1`, `"  SELECT 1  "`, `"  FROM t"`, `BEGIN` then `COMMIT`, and `query_arrow_payload("SELECT 1", ..)`. Group two, reading the epoch after each: `SET schema = 's1'`; `pool.execute_sql("SELECT 1; SET schema = 'main'", ..)`, which also returns to `main`; `SET no_such_option = 1` through `run_err`; `query_arrow_payload("SELECT 1; SELECT 2", ..)`; `"  INSERT INTO t VALUES (2)  "`; `SHOW TABLES`; `EXPLAIN ANALYZE SET schema = 'main'`; `pool.load_arrow_bulk("t".into(), BulkLoadSource::Rows { columns: vec!["id".into()], rows: vec![vec![DuckValue::Int(3)]] }, None, false, ..)`. Group three, reading the epoch around each marked step: `BEGIN`, then `ROLLBACK` (marked); `BEGIN`, `INSERT INTO t VALUES (?)` with `4`, `fail_next_commit(&pool, "t", 4)`, then `COMMIT` (marked) through `run_err`, which returns the conflict, then `ROLLBACK` through `run_err`, which reports no active transaction and clears the pool's transaction flag. Last, `BEGIN`, `INSERT INTO t VALUES (?)` with `5`, `SAVEPOINT a`, `INSERT INTO t VALUES (?)` with `6`, `ROLLBACK TO SAVEPOINT a` (marked), `COMMIT`. | The epoch equals `e0` after group one. Each statement of group two increases it by exactly 1, the failing `SET` included. Each marked step increases it by exactly 1; `BEGIN`, the cached inserts, `SAVEPOINT`, and the final successful `COMMIT` increase nothing. |

`fail_next_commit` is the ch02:t11 helper that commits a conflicting row from a second connection on the same database.

`test_statement_reuse_facts` cases:

| Text | `reuse_prepared` | `clears_prepared_statements` |
| --- | --- | --- |
| `SELECT ?` | true | false |
| `WITH x AS (SELECT 1) SELECT * FROM x` | true | false |
| `WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x` | true | false |
| `VALUES (1)` | true | false |
| `FROM t` | true | false |
| `(SELECT 1)` | true | false |
| `/* c */ SELECT 1` | true | false |
| `INSERT INTO t VALUES (?)` | true | false |
| `UPDATE t SET v = 1` | true | false |
| `DELETE FROM t` | true | false |
| `SELECT 1;` | true | false |
| `  SELECT 1` | false | false |
| `FROM t  ` | false | false |
| `  WITH x AS (SELECT 1) DELETE FROM t` | false | true |
| `INSERT INTO t VALUES (1)  ` | false | true |
| `SHOW TABLES` | false | true |
| `DESCRIBE t` | false | true |
| `EXPLAIN SELECT 1` | false | true |
| `EXPLAIN ANALYZE SET schema = 's2'` | false | true |
| `SELECT 1; SET schema = 's2'` | false | true |
| `SELECT 'a;b'` | false | true |
| `SET schema = 's1'` | false | true |
| `/* c */ SET schema = 's1'` | false | true |
| `RESET schema` | false | true |
| `SET VARIABLE x = 1` | false | true |
| `CALL pragma_version()` | false | true |
| `CREATE TABLE x (i INTEGER)` | false | true |
| `PRAGMA version` | false | true |
| `ATTACH ':memory:' AS a2` | false | true |
| `USE s1` | false | true |
| `ROLLBACK TRANSACTION` | false | true |
| `FROBNICATE` | false | true |

## 6. Edge Cases

- A keyword the scanner does not know, such as `FROBNICATE`, clears. Read-only statements off the allow-list (`SHOW`, `DESCRIBE`, `EXPLAIN`, `SUMMARIZE`, `PRAGMA`) clear too; that costs speed only.
- A `;` inside a literal makes the text count as multi-statement, so `SELECT 'a;b'` clears caches on every run. That only costs speed.
- `BEGIN` and a successful `COMMIT`, which `run_tx_control` routes to `begin_tx` and `commit_tx`, increase nothing. `ROLLBACK` and a failed `COMMIT` increase once. Transaction text that `run_tx_control` does not match, such as `ROLLBACK TRANSACTION`, reaches `execute_sql` and clears by the facts.
- A statement cancelled before its closure runs never ran and increases nothing.
- `load_arrow_bulk` increases the epoch on every call, with or without `create_if_missing`; it is a bulk path, so the flush cost does not matter.
- The bootstrap never increases the epoch; it runs before any statement is cached.
- The flush in step 3 runs for every closure, transaction control included; on a connection with an empty cache it does nothing.

## 7. Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo test -p vertebra-duckdb -q)
uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb -q --tb=short
sha256sum -c .tmp/bench/shared-venv-pth.sha256
```

Then run the chapter check.

## 8. Done When

- All ch02:t01, ch02:t11, and section 5 tests pass, and the chapter check passes.
- Every epoch increase happens inside a closure that a `WorkerSlot` runs under its connection lock, after the statement, `ROLLBACK`, failed `COMMIT`, savepoint replay, or Arrow load returns.
- No statement is cached yet: `exec.rs` still calls `conn.prepare` on every path.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
[^facts]: repo:src/rs/vertebra-duckdb/src/inner.rs::StatementFacts
[^worker]: repo:src/rs/vertebra-duckdb/src/inner.rs::WorkerSlot
[^run-on-pool]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::run_on_pool
[^savepoint]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::rollback_to_savepoint_tx
[^tx]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::rollback_tx
[^bulk]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::load_arrow_bulk
[^read-only]: repo:src/rs/vertebra-duckdb/src/sql.rs::is_read_only_sql
[^mutating]: repo:src/rs/vertebra-duckdb/src/sql.rs::is_mutating_sql
[^keyword]: repo:src/rs/vertebra-duckdb/src/sql.rs::leading_sql_keyword
[^exec-arrow]: repo:src/rs/vertebra-duckdb/src/exec.rs::query_arrow_payload_on_conn
[^exec-stream]: repo:src/rs/vertebra-duckdb/src/exec.rs::stream_arrow_shm_batches_on_conn
[^duckdb-rs]: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
