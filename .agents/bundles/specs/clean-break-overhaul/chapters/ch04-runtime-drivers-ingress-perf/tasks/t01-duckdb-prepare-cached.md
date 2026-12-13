---
type: Task
id: "ch04:t01"
chapter_id: ch04-runtime-drivers-ingress-perf
title: "DuckDB prepare_cached reuse and schema-epoch invalidation"
description: "Run cacheable single DuckDB statements through Connection::prepare_cached, keep multi-statement and schema-changing SQL on Connection::prepare, and flush every pooled connection's statement cache after DDL, rollbacks, and Arrow bulk loads through a shared schema epoch."
worksheet_format: full
status: stable
state: completed
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-duckdb/src/exec.rs:1-30"
  - "src/rs/vertebra-duckdb/src/exec.rs:91-192"
  - "src/rs/vertebra-duckdb/src/exec.rs:258-354"
  - "src/rs/vertebra-duckdb/src/exec.rs:636-670"
  - "src/rs/vertebra-duckdb/src/sql.rs:34-60"
  - "src/rs/vertebra-duckdb/src/sql.rs:140-183"
  - "src/rs/vertebra-duckdb/src/inner.rs:1-24"
  - "src/rs/vertebra-duckdb/src/inner.rs:58-87"
  - "src/rs/vertebra-duckdb/src/inner.rs:156-248"
  - "src/rs/vertebra-duckdb/src/inner.rs:274-322"
  - "src/rs/vertebra-duckdb/src/inner.rs:418-463"
  - "src/rs/vertebra-duckdb/src/inner.rs:559-572"
  - "src/rs/vertebra-duckdb/src/inner.rs:649-690"
  - "src/rs/vertebra-duckdb/src/inner.rs:743-973"
  - "src/rs/vertebra-duckdb/src/inner.rs:975-1029"
  - "src/rs/vertebra-duckdb/src/inner.rs:1075-1171"
  - "src/rs/vertebra-duckdb/src/inner.rs:1258-1283"
  - "src/py/tests/unit/db/adapters/duckdb/test_driver.py::test_duckdb_driver_queries_take_no_lease_and_cache_no_statement"
files:
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/sql.rs
tests:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
estimated_loc: 290
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 833dc3ee
sources:
  - id: duckdb-exec
    resource: "repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn"
    title: "DuckDB driver statement execution and Arrow bulk loaders"
  - id: duckdb-inner
    resource: "repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner"
    title: "DuckDB worker pool, transactions, and savepoints"
  - id: duckdb-sql
    resource: "repo:src/rs/vertebra-duckdb/src/sql.rs::is_mutating_sql"
    title: "DuckDB SQL classification and statement splitter"
tags:
  - duckdb
  - performance
  - prepared-statements
---

# ch04:t01 — DuckDB `prepare_cached` Reuse and Schema-Epoch Invalidation

## Objective & Scope Boundary

Every DuckDB statement calls `conn.prepare(...)` on each execution: `exec.rs` holds four such calls in `execute_statement_on_conn`, `query_rows_on_conn`, `query_arrow_payload_on_conn`, and `stream_arrow_shm_batches_on_conn`[^duckdb-exec]. This task routes cacheable single statements through `Connection::prepare_cached`, keeps multi-statement and schema-changing SQL on `Connection::prepare`, and flushes each pooled connection's statement cache when a pool-wide schema epoch moves[^duckdb-inner][^duckdb-sql].

Out of scope: `client.rs`, `broker.rs`, `_duckdb.pyi`, and the Python adapter config (`ch04:t02` wires the constructor argument), and the `make dev-ext EXT=duckdb` rebuild (`ch04:t08`). `DuckDBInner::open` keeps its twelve-argument signature so `client.rs` and `broker.rs` compile unchanged.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/exec.rs:1-30` — imports and `resolve_ordered_params(stmt: &duckdb::Statement<'_>, params)`.
- `src/rs/vertebra-duckdb/src/exec.rs:91-192` — `execute_statement_on_conn` (prepare at line 101, `MultipleStatement` fallback to `execute_batch`) and `query_rows_on_conn` (prepare at line 129).
- `src/rs/vertebra-duckdb/src/exec.rs:258-354` — `query_arrow_payload_on_conn` (prepare at line 271) and `stream_arrow_shm_batches_on_conn` (prepare at line 326).
- `src/rs/vertebra-duckdb/src/exec.rs:636-670` — bulk `INSERT` prepare inside `load_arrow_on_conn`; it stays on `conn.prepare`.
- `src/rs/vertebra-duckdb/src/sql.rs:34-60` — `is_read_only_sql` and private `has_multiple_statements`.
- `src/rs/vertebra-duckdb/src/sql.rs:140-183` — `is_mutating_sql`, `is_mutating_verb`, `leading_sql_keyword` (returns the upper-cased first keyword outside comments and literals).
- `src/rs/vertebra-duckdb/src/inner.rs:1-24` — imports and `STATEMENT_FACTS_CAPACITY`.
- `src/rs/vertebra-duckdb/src/inner.rs:58-87` — `StatementFacts` and `StatementFacts::scan`.
- `src/rs/vertebra-duckdb/src/inner.rs:156-248` — `WorkerSlot`, `WorkerSlot::spawn`, `WorkerSlot::execute`.
- `src/rs/vertebra-duckdb/src/inner.rs:274-322` — `DuckDBInner` fields and the `open` signature.
- `src/rs/vertebra-duckdb/src/inner.rs:418-463` — connection cloning, `apply_session_bootstrap` loop, and the `Self { ... }` literal at the end of `open`.
- `src/rs/vertebra-duckdb/src/inner.rs:559-572` — `run_on_pool`.
- `src/rs/vertebra-duckdb/src/inner.rs:649-690` — `execute_sql`.
- `src/rs/vertebra-duckdb/src/inner.rs:743-973` — `execute_many_sql`, `query_sql`, `query_arrow_payload`, `query_arrow_shm`, `stream_arrow_shm_batches`, `load_arrow_bulk`.
- `src/rs/vertebra-duckdb/src/inner.rs:975-1029` — `begin_tx`, `commit_tx`, `rollback_tx` (each calls `self.workers[0].execute`).
- `src/rs/vertebra-duckdb/src/inner.rs:1075-1171` — `rollback_to_savepoint_tx` and its journal replay.
- `src/rs/vertebra-duckdb/src/inner.rs:1258-1283` — `mod tests` header and `make_pool`.
- `src/py/tests/unit/db/adapters/duckdb/test_driver.py::test_duckdb_driver_queries_take_no_lease_and_cache_no_statement` — the `mode` parametrization and `settle` usage the new Python tests copy.

## Symbol & Signature Contracts

1. **`src/rs/vertebra-duckdb/src/sql.rs`**
   - Add `#[must_use] pub(crate) fn invalidates_schema_cache(sql: &str) -> bool`, returning `has_multiple_statements(sql) || matches!(leading_sql_keyword(sql).as_str(), "ALTER" | "DROP" | "CREATE" | "SET" | "USE" | "ATTACH" | "DETACH" | "LOAD" | "INSTALL" | "PRAGMA" | "RESET" | "REPLACE" | "COPY" | "IMPORT" | "EXPORT")`. A multi-statement string counts as schema-changing because a later statement in it can be DDL.
   - Add `#[must_use] pub(crate) fn cacheable_single_statement(sql: &str) -> Option<&str>`: `let trimmed = sql.trim();` return `None` when `trimmed.is_empty()` or `invalidates_schema_cache(trimmed)`; otherwise `Some(trimmed)`.
   - `has_multiple_statements` stays private; only `sql.rs` calls it.
2. **`src/rs/vertebra-duckdb/src/exec.rs`**
   - Import `duckdb::{CachedStatement, Statement}` and add:
     - `enum PreparedStatement<'conn> { Cached(CachedStatement<'conn>), Fresh(Statement<'conn>) }` with `Deref<Target = Statement<'conn>>` and `DerefMut`.
     - `impl PreparedStatement<'_> { fn discard(self) }` — calls `CachedStatement::discard` on `Cached`, drops `Fresh`.
     - `fn prepare_statement<'conn>(conn: &'conn Connection, sql: &str, use_statement_cache: bool) -> duckdb::Result<PreparedStatement<'conn>>` — `conn.prepare_cached(sql)` when `use_statement_cache`, else `conn.prepare(sql)`. `prepare_cached` trims its key, so padded and unpadded text share one entry.
   - Append `use_statement_cache: bool` as the last parameter of `execute_statement_on_conn`, `query_rows_on_conn`, `query_arrow_payload_on_conn`, and `stream_arrow_shm_batches_on_conn`. Each replaces its `conn.prepare(...)` call with `prepare_statement(conn, effective_sql, use_statement_cache)`.
   - Each of the four functions moves its bind-and-step body into a private helper that takes `&mut Statement<'_>` (`run_execute`, `collect_rows`, `collect_arrow_payload`, `collect_arrow_shm_batches`). The outer function calls the helper, and on `Err` calls `prepared.discard()` before returning the error. Cancellation returns (`DuckDBClientError::QueryTimeout`) take the same path.
   - `execute_statement_on_conn` keeps its `Err(duckdb::Error::MultipleStatement) if params.is_empty()` fallback to `conn.execute_batch`.
   - The bulk `INSERT` prepare in `load_arrow_on_conn` is unchanged.
3. **`src/rs/vertebra-duckdb/src/inner.rs`**
   - Add `pub const DEFAULT_STATEMENT_CACHE_SIZE: usize = 256;` next to `STATEMENT_FACTS_CAPACITY`, and import `AtomicU64` and `cacheable_single_statement`, `invalidates_schema_cache`.
   - `StatementFacts` gains `pub cacheable: bool` (`cacheable_single_statement(sql).is_some()`) and `pub invalidates_schema: bool` (`invalidates_schema_cache(sql)`), both set in `StatementFacts::scan` with a `///` doc line each.
   - `WorkerSlot` gains `observed_epoch: AtomicU64` (`AtomicU64::new(0)` in `spawn`). `WorkerSlot::execute` becomes `fn execute<T, F>(&self, cancel_flag: &Arc<AtomicBool>, schema_epoch: &AtomicU64, f: F)`. After the connection lock is held and the second cancel check passes, it loads `schema_epoch` with `Ordering::Acquire`; when the value differs from `self.observed_epoch.load(Ordering::Relaxed)` it calls `conn.flush_prepared_statement_cache()` and stores the new value with `Ordering::Relaxed`. The connection mutex serializes both accesses.
   - `DuckDBInner` gains `pub(crate) statement_cache_size: usize` and `schema_epoch: AtomicU64` (starts at `0`).
   - Add `pub fn open_with_statement_cache_size(<the twelve parameters of open, same order>, statement_cache_size: usize) -> Result<Arc<Self>, DuckDBClientError>` holding today's `open` body. After the `apply_session_bootstrap` loop it calls `conn.set_prepared_statement_cache_capacity(statement_cache_size)` on every connection (cloned connections start at the crate default of 16). `open` becomes a one-call delegate passing `DEFAULT_STATEMENT_CACHE_SIZE`.
   - Add `fn bump_schema_epoch(&self)` calling `self.schema_epoch.fetch_add(1, Ordering::Release)`.
   - `run_on_pool`, `begin_tx`, `commit_tx`, `rollback_tx`, and `rollback_to_savepoint_tx` pass `&self.schema_epoch` to `WorkerSlot::execute`.
   - `execute_sql`, `execute_many_sql`, and `query_sql` compute `let use_cache = self.statement_cache_size > 0 && facts.cacheable;` and `let invalidates = facts.invalidates_schema;` before `facts.named_sql` moves, pass `use_cache` to the `*_on_conn` call, and call `self.bump_schema_epoch()` after a successful `run_on_pool` when `invalidates` is true.
   - `query_arrow_payload` and `stream_arrow_shm_batches` read `self.statement_facts(&sql)` once and use `facts.mutating`, `facts.read_only`, and `facts.cacheable` in place of their direct `is_mutating_sql` and `is_read_only_sql` calls, then pass `use_cache` through.
   - `load_arrow_bulk` calls `self.bump_schema_epoch()` after a successful `run_on_pool`.
   - `rollback_tx` calls `self.bump_schema_epoch()` when `res.is_ok()`.
   - `rollback_to_savepoint_tx` binds the result of `self.workers[0].execute(...)`, calls `self.bump_schema_epoch()` unconditionally (the batch already ran `ROLLBACK`), then returns the result. Its replay passes `false` for `use_statement_cache`.

## Edge Cases & Error Semantics

- **Multi-statement SQL**: `"SELECT 1; SELECT 2"` and `"CREATE TABLE t(a INT); INSERT INTO t VALUES (1)"` are not cacheable, reach `conn.prepare`, keep the existing `MultipleStatement` behavior, and move the epoch after they succeed.
- **Whitespace**: `"  SELECT ?  "` and `"SELECT ?"` share one cache entry; whitespace-only SQL is not cacheable and keeps the existing empty-SQL error.
- **Schema change across workers**: worker 0 runs `ALTER TABLE items ADD COLUMN extra INT`; the epoch moves; a reader worker flushes its cache at the start of its next `execute` and `SELECT * FROM items` returns the new column.
- **Rollbacks**: `rollback_tx` and `rollback_to_savepoint_tx` move the epoch so statements bound against rolled-back catalog entries are dropped on every worker.
- **Arrow bulk load**: a load that creates the target table moves the epoch.
- **Failed or interrupted cached statement**: the handle is discarded and never returns to the cache.
- **`statement_cache_size == 0`**: `use_cache` is always false and every statement uses `conn.prepare`.
- **Named parameters**: the cache key is `named_sql` (the `$name` form), matching the text that is prepared today.

## Public-Seam Test Blueprint

Rust tests go in `src/rs/vertebra-duckdb/src/inner.rs` `mod tests` (the crate has no `rstest`; use a `for (sql, expected) in [...]` case table for the classifier):

- `test_cacheable_single_statement_classification` — `"SELECT 1"` → `Some("SELECT 1")`; `"  SELECT ?  "` → `Some("SELECT ?")`; `"SELECT 1; SELECT 2"`, `""`, `"   "`, `"-- note\nALTER TABLE t ADD COLUMN c INT"`, `"/* x */ DROP TABLE t"`, `"SET schema = 'alt'"`, `"create table t(a int)"` → `None`; `"SELECT 'a;b'"` → `Some(...)`.
- `test_statement_facts_report_cacheable_and_schema_flags` — `pool.statement_facts("SELECT 1").cacheable` is true; `pool.statement_facts("DROP TABLE t")` and `pool.statement_facts("SELECT 1; DROP TABLE t")` report `invalidates_schema == true` and `cacheable == false`.
- `test_cached_statements_survive_schema_changes_across_workers` — `make_pool(2)`; create and fill a table; run `SELECT * FROM t` three times through `query_sql` (reader worker); `ALTER TABLE t ADD COLUMN extra INTEGER` through `execute_sql`; the next `query_sql` reports the added column; `DROP TABLE t` then recreate with a `VARCHAR` column and assert the returned `DuckValue` type follows.
- `test_cached_statement_rollback_and_savepoint_invalidation` — `begin_tx`, `CREATE TABLE r(a INT)`, `SELECT count(*) FROM r`, `rollback_tx`; the next `SELECT count(*) FROM r` returns a catalog error (not a stale result); repeat with `savepoint_tx` + `rollback_to_savepoint_tx`.
- `test_failed_cached_statement_is_discarded` — run `SELECT CAST(? AS INTEGER)` with `"x"` (conversion error), then with `"7"`; the second call returns `7`.
- `test_statement_cache_disabled_with_zero_capacity` — `DuckDBInner::open_with_statement_cache_size(..., 0)`; repeated parameterized selects and an `ALTER TABLE` round trip return correct results, and `pool.statement_cache_size == 0`.

Python tests go in `src/py/tests/unit/db/adapters/duckdb/test_driver.py`, each `@pytest.mark.anyio` and `@pytest.mark.parametrize("mode", ["sync", "async"])`, using `settle(mode, ...)` and `DuckDBConfig(pool_max_size=2)`:

- `test_duckdb_repeated_statements_return_identical_results` — the same parameterized `SELECT` and `INSERT` text runs five times with different binds; padded text (`"  SELECT ?::INTEGER  "`) returns the same value.
- `test_duckdb_schema_changes_invalidate_cached_statements` — also `@pytest.mark.parametrize("statements", [("ALTER TABLE cache_items ADD COLUMN extra INTEGER",), ("DROP TABLE cache_items", "CREATE TABLE cache_items (id VARCHAR, name VARCHAR, extra INTEGER)"), ("DROP TABLE cache_items; CREATE TABLE cache_items (id VARCHAR, name VARCHAR, extra INTEGER)",)])`; create `cache_items (id BIGINT, name VARCHAR)`, warm `SELECT * FROM cache_items` twice, run each entry of `statements` through `driver.execute`, insert one row, and assert the next `select` returns a row with an `extra` key.
- `test_duckdb_rollback_invalidates_cached_statements` — `begin`, `CREATE TABLE`, warm a `SELECT`, `rollback`; the next `SELECT` raises `ProgrammingError`; then `begin`, `savepoint("sp")`, `CREATE TABLE`, warm, `rollback_to_savepoint("sp")`, and the `SELECT` raises `ProgrammingError`.
- `test_duckdb_arrow_load_invalidates_cached_statements` — `load_from_arrow` into a new table with a `pyarrow` table, then `select("SELECT * FROM <table>")` returns the loaded rows.
- These tests execute at `ch04:t08`, after the serialized `make dev-ext EXT=duckdb` rebuild.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --all-targets --locked -- -D warnings
rg -n "\.prepare\(" src/rs/vertebra-duckdb/src/exec.rs
uv run --no-sync ruff check src/py/tests/unit/db/adapters/duckdb/test_driver.py
```

The `rg` command lists two hits: `prepare_statement` and the bulk `INSERT` in `load_arrow_on_conn`.

## Acceptance Criteria

- [ ] `execute_statement_on_conn`, `query_rows_on_conn`, `query_arrow_payload_on_conn`, and `stream_arrow_shm_batches_on_conn` take `use_statement_cache` and reach `Connection::prepare_cached` through `prepare_statement` for cacheable single statements.
- [ ] Multi-statement SQL and schema-changing statements use `Connection::prepare`; schema changes, `rollback_tx`, `rollback_to_savepoint_tx`, and `load_arrow_bulk` move `schema_epoch`, and every worker flushes its cache on its next `execute`.
- [ ] A failed or interrupted cached statement is discarded.
- [ ] `DuckDBInner::open` keeps its signature and delegates to `open_with_statement_cache_size` with `DEFAULT_STATEMENT_CACHE_SIZE`.
- [ ] `cargo test -p vertebra-duckdb`, Clippy, and Ruff on `test_driver.py` pass.

## Notes & Discoveries

- `duckdb = "=1.20001.0"` (`src/rs/vertebra-duckdb/Cargo.toml`) exports `Connection::prepare_cached(&self, sql: &str) -> Result<CachedStatement<'_>>`, `Connection::set_prepared_statement_cache_capacity(&self, capacity: usize)`, `Connection::flush_prepared_statement_cache(&self)`, and `CachedStatement::discard(self)`. `CachedStatement` derefs to `Statement` and returns to the cache on drop.
- `Connection::try_clone` gives each clone its own cache with capacity 16, so the capacity call runs per connection.
- Every statement reaches a connection through `DuckDBInner::execute_sql`, `execute_many_sql`, `query_sql`, `query_arrow_payload`, or `stream_arrow_shm_batches`; client methods that call those (including the `fetch_json_bytes`, `fetch_msgpack_bytes`, `fetch_raw_json_value`, and `fetch_structs` methods `ch03:t13` adds through `run_statement` or `query_sql`) reuse statements with no further change.

Invalidate metadata while holding the connection lock, including when an earlier statement in a failed batch changes the schema.
