---
type: Spec
parent_flow: perf-headroom
chapter_id: ch02-duckdb-statement-reuse
title: DuckDB Statement Reuse
description: Reuse prepared statements through each DuckDB connection's statement cache, clear every cache after any text outside a short read-only allow-list, prove results, errors, and transactions identical against a cache-off pool, wire statement_cache_size, decide the two DuckDB comparator allow-list entries from a measurement, and skip bootstrap SET statements that only restate a verified engine default.
status: stable
state: planned
planning_status: complete
depends_on_chapters: [ch01-bench-baseline]
replan_trigger: null
planning_quality: standard
planning_degraded_reason: null
plan_revision: 3
plan_commit: 4bec977f3
current_task: null
last_verified_checkpoint: null
last_reviewed_commit: null
generated: { by: flow/0.40.0, at: "2026-12-11T22:00:00Z" }
verified: [{ by: agent:code-reviewer, at: 2026-12-11T22:13:03Z, commit: 93a3ffab8 }]
sources:
  - id: root
    resource: repo:.agents/bundles/specs/perf-headroom/spec.md
    title: "Root requirements R2.1 to R2.5 and the measurement, keep, environment, and annotation rules"
  - id: allocator
    resource: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
    title: "Per-phase DuckDB timings and the reused-statement probe"
  - id: headroom
    resource: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
    title: "Projected DuckDB gains and the extension autoload defect"
  - id: exec
    resource: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
    title: "Statement execution functions that prepare on every call"
  - id: inner
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner
    title: "Worker pool, statement facts, transaction journal, savepoint replay, and session bootstrap"
  - id: sql
    resource: repo:src/rs/vertebra-duckdb/src/sql.rs::is_read_only_sql
    title: "First-keyword read-only and mutating classifiers"
  - id: db-config
    resource: repo:src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig
    title: "Bootstrap SET statement generator"
  - id: comparators
    resource: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
    title: "Comparator allow-list and the 1.0 median-ratio threshold"
  - id: duckdb-bench
    resource: repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report
    title: "DuckDB adapter benchmark cases"
  - id: ch01
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
    title: "Release Benchmark Environment, Quiet-Host Rule, and Aggregation Rule"
  - id: duckdb-rs
    resource: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs
    title: "duckdb-rs 1.20001.0 statement cache, CachedStatement, and Connection::prepare"
  - id: libduckdb
    resource: https://crates.io/crates/libduckdb-sys/1.20001.0
    title: "Bundled DuckDB v2.0.1 C++ source in libduckdb-sys 1.20001.0"
tags: [performance, duckdb, prepared-statements, benchmarks]
---

# DuckDB Statement Reuse

<!-- truth: start -->
- Each DuckDB worker connection keeps an LRU cache of prepared statements; a repeated cached statement skips parse and prepare.[^exec][^duckdb-rs]
- A statement is cached only when it is one statement with no `;` before its trailing `;`, has no leading or trailing whitespace, and starts with `SELECT`, `WITH`, `VALUES`, `FROM`, `INSERT`, `UPDATE`, or `DELETE`.
- The execute entry points cache only mutating text that returns no rows.
- Savepoint replay never uses the cache.
- A shared epoch clears every connection's cache. Clearing is the default: the epoch increases after every text that is not cached unless it is a single `SELECT`, `WITH` query, `FROM`, or `VALUES` statement, and after every savepoint replay, `ROLLBACK`, failed `COMMIT`, and Arrow bulk load.
- The epoch increases inside the worker closure, after the statement returns and while the worker's connection lock is held; each worker flushes its cache before its next statement.
- `test_cache_off_parity` runs every known state-changing statement kind against a cached pool and a cache-off pool and is the acceptance proof that behaviour is unchanged.
- A cached statement returns to the cache only after a successful run whose result has at most 256 rows and under 64 KiB.
- `DuckDBConfig.statement_cache_size` sets the cache size per connection (default 256); `0` takes exactly today's `conn.prepare` path.
- DuckDB re-binds a cached statement when the catalog changes, so `ALTER` and `DROP` show up on the next run.[^libduckdb]
- Errors, error classes, and transaction behaviour match today's.
- Bootstrap skips `SET parquet_metadata_cache = false` and `SET enable_http_metadata_cache = false`, which equal the engine defaults; final session settings stay the same.[^libduckdb]
- With the shipped defaults, opening a pool still loads `parquet` and `httpfs`; see Non-Goals.
- Each DuckDB comparator allow-list entry is removed unless `point_select_1` is its only failing case and its five-round median ratio is above 1.0; a kept entry states the measured ratio.[^comparators]
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 What Changes

Every DuckDB call prepares its SQL again. Prepare alone costs 116 to 249 us. A reused prepared statement takes `SELECT 1` from 280 us to 82 us and the 1,000-row scan from 412 us to 140 us.[^allocator]

`exec.rs` calls `Connection::prepare` in four functions: `execute_statement_on_conn`, `query_rows_on_conn`, `query_arrow_payload_on_conn`, and `stream_arrow_shm_batches_on_conn`.[^exec] `duckdb-rs` already ships `Connection::prepare_cached`, which this driver never calls.[^duckdb-rs]

`is_read_only_sql` and `is_mutating_sql` look only at the first keyword, so `SELECT 1; SET schema = 's2'` and `EXPLAIN ANALYZE SET schema = 's2'` are classed read-only.[^sql] Both change the current schema. Any cache rule that lists the statements that clear will miss one, so this chapter lists the few that do not.

`DuckDBConfig.statement_cache_size` exists and is documented, but `_native_client_kwargs` never passes it.

The session bootstrap issues `SET` statements for options that only the `parquet` and `httpfs` extensions register. DuckDB autoloads an extension to run such a `SET`, even when the value is the default.[^headroom][^libduckdb]

### 1.2 Verified Engine Behaviour

Every row below is read from the `duckdb` 1.20001.0 crate source or the DuckDB v2.0.1 source bundled in `libduckdb-sys` 1.20001.0.

| Behaviour | Source |
| --- | --- |
| `prepare_cached` keys the cache by `sql.trim()` and, on a miss, prepares the trimmed text. A hit removes the entry while the statement is in use. With capacity 0 an entry is inserted and evicted at once. | `cache.rs` `StatementCache::get`, `cache_stmt`[^duckdb-rs] |
| A dropped `CachedStatement` returns to the cache with bindings cleared; `discard()` finalizes it. | `cache.rs` `Drop for CachedStatement`[^duckdb-rs] |
| A statement keeps its last materialized result until it runs again, is evicted, or the cache is flushed. No public call clears it. | `statement.rs`; `raw_statement.rs` `execute` calls `reset_result`[^duckdb-rs] |
| `Statement::execute` returns `duckdb_rows_changed` but materializes the full result, even for a `SELECT`. | `raw_statement.rs` `execute`[^duckdb-rs] |
| Each connection starts with capacity 16; `try_clone` builds a fresh empty cache. | `lib.rs` `STATEMENT_CACHE_DEFAULT_CAPACITY`, `try_clone`[^duckdb-rs] |
| `Connection::prepare` on multi-statement text runs every statement but the last, then prepares the last. `Error::MultipleStatement` is never constructed. | `inner_connection.rs` `prepare`; `error.rs`[^duckdb-rs] |
| A prepared statement re-binds before running when parameter types differ, when any parameter type was unresolved at prepare, or when the catalog oid or version of a database it reads or writes has changed. | `src/main/prepared_statement_data.cpp` `RequireRebind`, `CheckCatalogIdentity`[^libduckdb] |
| Any plan that reads a table re-binds on every execution. A plan that reads no table, such as `INSERT INTO t VALUES (?)`, does not. | `src/optimizer/optimizer.cpp` `ContainsDataSource` sets `always_require_rebind`[^libduckdb] |
| The catalog version is per transaction: local DDL assigns a new uncommitted version, so a rollback or another connection's commit changes it. | `src/transaction/duck_transaction_manager.cpp` `PushCatalogEntry`, `GetCatalogVersion`[^libduckdb] |
| A re-bind takes result names and types from the new plan; changed types raise no error. A missing table raises the binder's catalog error, whose `LINE 1:` excerpt quotes the prepared text. | `src/planner/binder/statement/bind_execute.cpp`[^libduckdb] |
| Search path (`SET schema`, `SET search_path`, `USE`) lives in the client's `ClientData`, outside the catalog. `RequireRebind` never checks it, and `ROLLBACK` does not restore it. | `src/main/settings/custom_settings.cpp` `SearchPathSetting::SetLocal`[^libduckdb] |
| `SET` of an option no loaded extension registers autoloads the extension that owns it. | `src/execution/operator/helper/physical_set.cpp` `SetVariable`; `extension_entries.hpp`[^libduckdb] |
| `parquet_metadata_cache` defaults to `false`. | `extension/parquet/parquet_extension.cpp` `AddExtensionOption`[^libduckdb] |
| `enable_http_metadata_cache` is a core setting with default `"false"`. | `src/include/duckdb/main/settings.hpp` `EnableHTTPMetadataCacheSetting`[^libduckdb] |
| `httpfs_connection_caching` belongs to `httpfs`, whose source is not in the bundle, so its default is unverified. | `extension_entries.hpp` `EXTENSION_SETTINGS`[^libduckdb] |

Probes on the DuckDB 2.0.1 Python wheel confirm four more behaviours the design depends on:

- `EXPLAIN ANALYZE SET schema = 's2'` runs the `SET` and changes the current schema.
- Under `SET search_path = 'db2.main,memory.main'`, `CREATE TABLE IF NOT EXISTS t` creates `db2.main.t` even when `memory.main.t` exists, and an unqualified `INSERT INTO t` then writes to `db2.main.t`.
- `ROLLBACK` undoes an `ATTACH` made inside the transaction.
- A `COMMIT` fails with `Failed to commit: PRIMARY KEY or UNIQUE constraint violation` when another connection committed the same key first, and the transaction ends.

Two consequences shape the design. Session state outside the catalog can make a cached plan stale, and a plan that reads no table never re-binds, so the driver clears caches after every text it cannot prove leaves session state alone. A table-reading statement still re-binds on every run, so reuse saves parse and the initial prepare. That matches the probe: `SELECT v FROM t WHERE id = ?` goes from 606 us to 313 us.[^allocator]

## 2. Requirements, Concrete Contracts & Architecture

Requirements served, worded as in the root spec:[^root]

| ID | Requirement | Size |
| --- | --- | --- |
| R2.1 | DuckDB execution paths reuse prepared statements for single statements through a per-connection statement cache; the execute entry points reuse only mutating text that returns no rows. Multi-statement text, text with leading or trailing whitespace, and savepoint replay are never cached. Every text that is not reused clears every connection's cache unless it is a single `SELECT`, `WITH` query, `FROM`, or `VALUES` statement; a rollback, a failed commit, and an Arrow bulk load clear it too. | M |
| R2.2 | Results, errors, and transaction behaviour stay the same, including after a schema change or a `SET schema` between two runs of one statement. A cached statement retains a result only under both a row limit and a byte limit. A differential test against a pool with the cache off proves it. | |
| R2.3 | Each DuckDB comparator allow-list entry is removed when its case passes the comparator threshold, or keeps an accurate reason. | |
| R2.4 | Session bootstrap skips each `SET` whose value equals a verified engine default; final session settings are identical. | M |
| R2.5 | `DuckDBConfig.statement_cache_size` sets the cache size per connection, and `0` takes exactly today's prepare path. | |

This chapter reads "reused" in R2.1 as the `reuse_prepared` fact: a text the cache accepts on some path never clears, even on a path that does not cache it, because it is a single `SELECT`, `WITH`, `VALUES`, `FROM`, `INSERT`, `UPDATE`, or `DELETE` statement, none of which changes session state.

### Execution Paths

| Entry point | Function | Statement cache |
| --- | --- | --- |
| `execute`, `execute_dml`, cursor `execute` without rows, broker `Execute` | `execute_statement_on_conn` | Used when `reuse_prepared` and the text is mutating and returns no rows |
| `execute_many`, cursor `executemany` | `execute_statement_on_conn` once per parameter set | Same as `execute`; one prepare per call instead of one per set |
| `fetch_rows`, `fetch_dicts`, `fetch_value`, cursor queries, broker row queries | `query_rows_on_conn` | Used when `reuse_prepared` |
| `select_to_arrow`, broker Arrow queries | `query_arrow_payload_on_conn` | Used when `reuse_prepared` |
| `stream_arrow_batches` | `stream_arrow_shm_batches_on_conn` | Used when `reuse_prepared` |
| Savepoint rollback replay | `execute_statement_on_conn` | Never used |
| `load_from_arrow` row fallback | `load_arrow_on_conn` | Not used: the generated `INSERT` is prepared once per call and already reused across rows |
| `load_from_arrow` DDL and appender, transaction control, bootstrap, extensions, init statements | `execute_batch` or `Appender` | No prepared statement; `load_from_arrow`, `ROLLBACK`, and a failed `COMMIT` still clear |

"Used" also requires a cache capacity above 0.

### Contracts

**Statement facts.** `StatementFacts::scan` gains two fields, computed once per text and cached with the other facts.[^inner] With `single = !sql.trim_end().trim_end_matches(';').contains(';')` and `keyword = leading_sql_keyword(sql)`:

- `reuse_prepared` is true when `single` holds, `sql.trim().len() == sql.len()`, and `keyword` is one of `SELECT`, `WITH`, `VALUES`, `FROM`, `INSERT`, `UPDATE`, `DELETE`.
- `allow_listed` is `single && !mutating && keyword` is one of `SELECT`, `WITH`, `FROM`, `VALUES`, where `mutating` is the existing `is_mutating_sql` fact, which finds DML after a leading `WITH`.[^sql] It is local to `scan`.
- `clears_prepared_statements` is `!reuse_prepared && !allow_listed`.

`leading_sql_keyword` is the scanner `is_read_only_sql` and `is_mutating_sql` already use: it skips whitespace, `--` and `/* */` comments, quoted text, and punctuation such as `(`, so `(SELECT 1)` and `/* c */ SET schema = 's1'` lead with `SELECT` and `SET`. A `;` inside a literal or comment also makes `single` false. That only costs speed.

**Cache invalidation.** The default is to clear: a text that is not reused avoids clearing only by matching the allow-list. One rule set covers every text that reaches a worker:

| Text | Cached | Epoch increases |
| --- | --- | --- |
| Single `SELECT`, `WITH`, `VALUES`, `FROM`, `INSERT`, `UPDATE`, or `DELETE` statement (a `WITH` that leads into DML included), no surrounding whitespace | Yes; the execute entry points only when the text is mutating and returns no rows | No |
| Single `SELECT`, `FROM`, or `VALUES` statement, or `WITH` query with no DML, with surrounding whitespace | No | No |
| Every other text: `EXPLAIN` (`EXPLAIN ANALYZE SET` included), `SHOW`, `DESCRIBE`, `SUMMARIZE`, `PRAGMA`, `CALL`, `SET`, `RESET`, `USE`, `ATTACH`, `DETACH`, DDL, secret DDL, transaction text that `run_tx_control` does not match, any keyword the scanner does not know, multi-statement text, and DML with surrounding whitespace | No | Yes |
| Savepoint replay | No: every replayed op runs with reuse off | Yes, once per replay |
| `BEGIN` and a successful `COMMIT` through `run_tx_control` | No | No |
| `ROLLBACK`, and a `COMMIT` that fails, through `run_tx_control` | No | Yes, once |
| `load_from_arrow` | No | Yes, once per call: `create_if_missing` can create a table that an unqualified name resolves to under a multi-database search path |
| Any text when the capacity is 0 | No: every path calls `conn.prepare` | By the rows above; flushing an empty cache does nothing |

Read-only statements off the allow-list, such as `SHOW TABLES`, clear on every run. That only costs speed.

Mechanism:

- `DuckDBInner` gains `statement_cache_epoch: Arc<AtomicU64>`. Each `WorkerSlot` holds a clone, `cache_epoch`, and its own `seen_cache_epoch: AtomicU64`.
- Flush: `WorkerSlot::execute`, after taking the connection lock and passing both cancel checks, and before calling the closure, compares `cache_epoch` with `seen_cache_epoch`. On a difference it calls `conn.flush_prepared_statement_cache()` and stores the new value.
- Increase: `execute_sql`, `execute_many_sql`, `query_sql`, `query_arrow_payload`, and `stream_arrow_shm_batches` capture `Option<Arc<AtomicU64>>`, `Some` only when the facts set `clears_prepared_statements`, in the closure they pass to `run_on_pool`. The closure calls `fetch_add(1, Ordering::Release)` after the statement function returns, whether it returned `Ok` or `Err`, and before the closure returns. The worker's connection lock is still held, so no other thread runs a stale plan on that connection in between.
- Savepoint replay: the closure in `rollback_to_savepoint_tx` runs `ROLLBACK; BEGIN TRANSACTION`, replays every op with reuse off, and then increases the epoch whether the replay succeeded or failed, before it returns.
- Transaction control: the closure in `rollback_tx` increases the epoch after `ROLLBACK` returns, `Ok` or `Err`; the closure in `commit_tx` increases it only when `COMMIT` returns `Err`. `begin_tx` increases nothing.
- Arrow load: the closure in `load_arrow_bulk` increases the epoch after `load_arrow_on_conn` returns, on every call.
- Bootstrap runs in `open`, before any statement is cached, and increases nothing.
- A statement cancelled before its closure runs never ran, so it increases nothing.
- The increase follows the statement, so a worker that flushes after the increase also sees any global change the statement made. The epoch clears every connection's cache because `SET GLOBAL`, `ATTACH`, and `DETACH` change state that every connection sees.

**Prepared statement handle.** `exec.rs` gains a private `PreparedOnConn<'conn>` that derefs to `duckdb::Statement<'conn>`, and `prepare_on_conn(conn: &'conn Connection, sql: &str, reuse: bool) -> duckdb::Result<PreparedOnConn<'conn>>`.

- `reuse == false`: `conn.prepare(sql)`, exactly as today.
- `reuse == true`: `conn.prepare_cached(sql)`. Reuse is granted only to text without surrounding whitespace, so the prepared text equals the given text and every error quotes it unchanged. There is no fallback path.
- `keep_if_small(rows, bytes)` marks a cached handle for return when `retains_result(rows, bytes)` holds: `rows <= RETAINED_RESULT_ROW_LIMIT` (256) and `bytes < RETAINED_RESULT_BYTE_LIMIT` (65,536). `RETAINED_RESULT_BYTE_LIMIT` replaces the `65_536` literal that is the inline Arrow threshold in `query_arrow_payload_on_conn`. An unmarked handle's `Drop` calls `CachedStatement::discard`, so errors, cancellation, and large results finalize the statement, as today.
- Each function measures the result it leaves behind:

| Function | Rows | Bytes |
| --- | --- | --- |
| `execute_statement_on_conn` | `stmt.row_count()` | `0`: reuse is granted only to mutating text that returns no rows, whose result is the one-row changed count |
| `query_rows_on_conn` | Rows read | `retained_value_bytes` summed over every value, counted only for a cached handle and only while rows read stay within the row limit |
| `query_arrow_payload_on_conn` | Total rows | `ipc_buf.len()` |
| `stream_arrow_shm_batches_on_conn` | Total rows | Sum of the payloads' `byte_len` |

`retained_value_bytes(&DuckValue) -> usize` counts `size_of::<DuckValue>()` plus the byte length of `Text`, `Blob`, `Geometry`, and `Enum` values, and recurses into `List`, `Array`, `Struct`, `Map`, and `Union` members.

**Capacity.** `inner.rs` gains `pub const DEFAULT_STATEMENT_CACHE_CAPACITY: usize = 256`, a `statement_cache_capacity: AtomicUsize` on `DuckDBInner`, and `pub fn set_statement_cache_capacity(&self, capacity: usize)`, which stores the value and applies it to every worker connection under that worker's lock. `open` applies the default to every connection. Entry points pass `reuse = facts.reuse_prepared && capacity > 0`; the execute entry points also require `facts.mutating && !facts.returns_rows`. Both native clients gain a keyword-only `statement_cache_size: int = 256`. `_DuckDBDriverBase._native_client_kwargs` passes `max(0, int(config.statement_cache_size))`.

**Differential proof.** `test_cache_off_parity` (ch02:t11) is the acceptance proof for R2.2. It runs one script against a cached pool and a cache-off pool and asserts identical results, error classes, and error messages at every step, then identical tables and contents. The script follows each state-changing step with the same parameterised `INSERT` and `SELECT` that ran, and were cached, before it. Its matrix covers `SET schema`, `SET search_path`, `RESET schema`, `USE`, `ATTACH` and `DETACH`, `CREATE OR REPLACE TABLE`, `ALTER TABLE`, `DROP` and `CREATE`, a temporary table shadowing a table, `EXPLAIN ANALYZE SET schema`, multi-statement text ending in a read-only statement, `load_from_arrow` with `create_if_missing` under a two-database search path, `ROLLBACK` after `ATTACH`, a failed `COMMIT`, and savepoint rollback across a schema switch. When a new state-changing statement kind is found, it is added to the matrix.

**Bootstrap skip.** In `DuckDBInner::open`, the statements passed to `apply_session_bootstrap` omit `SET parquet_metadata_cache = false` and `SET enable_http_metadata_cache = false`, the exact text `DuckdbConfig::bootstrap_statements` emits.[^db-config] A statement is kept when `custom_config` has the same setting name, compared trimmed and case-insensitive.

- `DuckdbConfig::bootstrap_statements`, `DuckDBInner.bootstrap_statements`, the native `bootstrap_statements` property, and `executed_bootstrap_statements` keep returning the full list.
- Every other statement, `httpfs_connection_caching` included, runs as today.

**Open benchmark case.** `capture_duckdb_report` gains case `open_pool` for `vertebra-duckdb-sync`.[^duckdb-bench] It times `SyncDuckDBDriver(open_cfg).close()`, where `open_cfg` is the capture config with `pool_max_size=1`, `parquet_metadata_cache=False`, and `enable_http_metadata_cache=False`. `COMPARATORLESS_CASES` lists it.

**Allow-list decision.** `vertebra-duckdb-sync` and `vertebra-sqlspec-duckdb-sync` are decided separately after five release rounds of the comparator check at its 1.0 ratio.

- In every round, every compared case of the driver prints `[PASS]`. `[SKIP]` lines are ignored. `[ALLOW]`, `[FAIL]`, and `[MISSING]` count as failures. A passing driver loses its entry.
- A driver whose only failing case is `point_select_1` keeps its entry only when the median of its five rounds' ratios is above 1.0, with the one fixed reason in ch02:t09; otherwise it loses its entry.
- Any other failure keeps the entry unchanged and blocks ch02:t09.

### Measurement Procedure

Run in ch01's Release Benchmark Environment, never in the shared `.venv`. Apply ch01's Quiet-Host Rule before each round.[^ch01]

1. `source .tmp/bench-env.sh`, set `T=.tmp/bench/ch02-<task>`, and set `SO=$("$PYO3_PYTHON" -c "import vertebra._duckdb as m; print(m.__file__)")`.
2. Before editing Rust, build the parent commit with `uv run --no-sync maturin develop --uv -r -m src/rs/vertebra-duckdb/Cargo.toml` and copy `$SO` to `$T/before/`.
3. After the change, build the same way and copy `$SO` to `$T/after/`. Run `sha256sum -c .tmp/bench/shared-venv-pth.sha256`.
4. For `r` in 1 to 5, and `side` in `before` then `after`, copy `$T/$side/$(basename "$SO")` to `$SO` and run the task's captures with ch01's flags: `--iterations 1000 --warmup 100`.
5. Finish with the `after` file in place.
6. Read medians with `jq -r '.cases[] | [.driver, .case, .median_ms] | @tsv' <file>`. Aggregate with ch01's Aggregation Rule.

Gain is `(before median - after median) / before median * 100`. A change stays only if, for every deciding case, the median improves by more than the spread, where spread is the larger of the two sides' (maximum minus minimum) across the five rounds. Otherwise the task reverts the change, keeps its tests and benchmark, and records the result. The commit body lists, per deciding case, both medians, both spreads, the gain, and the decision.

### Architecture

No component gains a responsibility. The DuckDB worker pool gains a per-pool epoch and a capacity setter. The native DuckDB clients gain one keyword argument.

ch05-async-completion-path edits `src/rs/vertebra-duckdb/src/client.rs` after this chapter: the async client's `spawn_cancellable` and `spawn_blocking_op`. It also reads `cursor.rs` `AsyncDuckDBCursor`. ch02:t05 edits only the constructor macro in `client.rs`, and ch05 starts after this chapter.

### Non-Goals / Out-of-Scope

| Item | Reason |
| --- | --- |
| The async client's thread hand-off | Owned by ch05-async-completion-path. |
| Skipping `SET httpfs_connection_caching` | Its default lives in the `httpfs` source, which is not on this machine; the statement stays. |
| Changing the default `parquet_metadata_cache=True` or `httpfs_connection_caching=True` | Changes a config default. With those defaults, an open still loads `parquet` and `httpfs`. |
| Renaming the native `SET httpfs_connection_caching` to the `http_keep_alive` the Python list reports | Changes which setting is applied. |
| Caching the `load_from_arrow` row-fallback `INSERT` | Generated per call and already reused across rows. |
| Caching non-mutating or row-returning text on the execute entry points | `Statement::execute` materializes the full result, whose size is unknown without reading it. `sql_returns_rows` does not list `FROM`, so only `facts.mutating` keeps `FROM t` out. `run_statement` already routes row-returning text to the row path. |
| Removing the `Error::MultipleStatement` branch in `execute_statement_on_conn` | Unreachable with this crate version, but harmless; outside the requirements. |
| Engines other than DuckDB | Not in this chapter. |

### Failure Modes / Invariants

- A cache hit on multi-statement text would skip the leading statements. Text with an inner `;` is never cached.
- `SELECT 1; SET schema = 's2'` is classed read-only by its first keyword, but it is not a single statement, so it increases the epoch.
- `EXPLAIN ANALYZE SET schema = 's2'` is classed read-only by its first keyword, but `EXPLAIN` is not on the allow-list, so it increases the epoch. So does any keyword the scanner does not know.
- `load_from_arrow` with `create_if_missing` can create `db2.main.t` while a cached `INSERT INTO t` is bound to `memory.main.t`; the increase after every load flushes it.
- After a `ROLLBACK` that undoes an `ATTACH`, a cached insert into the detached database would raise a binder error where a fresh prepare raises a catalog error; the increase after every `ROLLBACK` and failed `COMMIT` flushes it.
- A cached `INSERT` that reads no table does not re-bind after `SET schema`. The epoch flush makes the next run on every worker prepare fresh.
- Savepoint replay re-runs journaled `SET` statements. Replay prepares every op fresh, and the increase after it flushes plans cached under the session state the replay replaced.
- Another thread could take the worker between a session change and a late epoch increase; the increase happens inside the closure, under the connection lock, so it cannot.
- A failed or cancelled run never returns its statement to the cache, so a half-read result is never kept.
- A kept statement holds its last result, at most 256 rows and under 64 KiB, until it runs again or leaves the cache.
- Text with surrounding whitespace is never cached, so every error quotes the text as given.
- The epoch flush runs only under the worker's connection lock, so it never races a statement on that connection.
- Skipping a default-valued `SET` never changes a setting, because a later `custom_config` value would have been overwritten by today's `SET`; such statements are kept.

## 3. Documentation & OKF Knowledge Plan

ch02:t10 updates two knowledge chapters:

- `knowledge/domains/data/database-driver-limitations.md`: the two DuckDB rows of the adapter results table; the `Statement Facts Cache` bullet, whose claim that Arrow entry points rescan SQL stops being true; and one new bullet on statement reuse, cache clearing, and the bootstrap skip.
- `knowledge/testing/benchmarks-and-free-threaded.md`: the allow-list count, the two DuckDB allow-list bullets, and the comparator-less case list. ch01:t01 and ch01:t03 edit this file earlier in the stack; ch02:t10 rebases on that text.

No `docs/` page names the changed internals.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R2.1 | ch02:t01, ch02:t11, ch02:t02, ch02:t03 |
| R2.2 | ch02:t01, ch02:t11, ch02:t02, ch02:t03 |
| R2.3 | ch02:t09, ch02:t10 |
| R2.4 | ch02:t07, ch02:t08, ch02:t10 |
| R2.5 | ch02:t04, ch02:t05, ch02:t06 |

## 5. Implementation Plan

- [ ] **ch02:t01** — Pin statement results across schema, transaction, and savepoint changes. ([t01-pin-statement-behaviour.md](tasks/t01-pin-statement-behaviour.md))
- [ ] **ch02:t02** — Clear every connection's statement cache unless the text is reused or allow-listed. ([t02-cache-invalidation.md](tasks/t02-cache-invalidation.md))
- [ ] **ch02:t03** — Reuse prepared statements through the connection cache. ([t03-prepared-statement-reuse.md](tasks/t03-prepared-statement-reuse.md))
- [ ] **ch02:t04** — Set the statement cache capacity per pool. ([t04-statement-cache-capacity.md](tasks/t04-statement-cache-capacity.md))
- [ ] **ch02:t05** — Accept `statement_cache_size` in the native clients. ([t05-statement-cache-size.md](tasks/t05-statement-cache-size.md))
- [ ] **ch02:t06** — Pass `statement_cache_size` from `DuckDBConfig`. ([t06-driver-statement-cache-size.md](tasks/t06-driver-statement-cache-size.md))
- [ ] **ch02:t07** — Add the DuckDB `open_pool` benchmark case. ([t07-open-pool-benchmark.md](tasks/t07-open-pool-benchmark.md))
- [ ] **ch02:t08** — Skip bootstrap statements that restate engine defaults. ([t08-bootstrap-default-skip.md](tasks/t08-bootstrap-default-skip.md))
- [ ] **ch02:t09** — Decide the two DuckDB comparator allow-list entries. ([t09-allow-list-decision.md](tasks/t09-allow-list-decision.md))
- [ ] **ch02:t10** — Record DuckDB statement reuse in the knowledge chapters. ([t10-knowledge-sync.md](tasks/t10-knowledge-sync.md))
- [ ] **ch02:t11** — Pin cache-off parity across session and catalog changes. ([t11-cache-off-parity.md](tasks/t11-cache-off-parity.md))

Chapter check, under 60 seconds on a warm build. The Python tests load the `_duckdb` that the last Rust-editing task rebuilt in release mode inside the environment:

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -p vertebra-duckdb --all-targets -q -- -D warnings && cargo test -p vertebra-duckdb -q)
uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb tools/benchmarks/adapters/sql src/py/tests/unit/db/adapters/duckdb/test_config.py src/py/tests/unit/tools/test_adapter_benchmarks_sql.py
uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb tools/benchmarks/adapters/sql
uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_config.py src/py/tests/unit/tools/test_adapter_benchmarks_sql.py -q --tb=short
```

## 6. Current State & Remaining Plan Snapshot

- State: planned. No task has started.
- Starts after ch01-bench-baseline records the release baseline.
- t01, t11, t02, t03, t04, t05, and t06 run in that order; t11 follows t01 and precedes t02, so every pinning test exists before the invalidation and reuse changes. t07 has no dependency. t08 follows t06 and t07; t09 follows t08; t10 closes the chapter.
- If t03 reverts under the keep rule, t04 to t06 still ship: they wire a documented setting that today has no effect.

[^root]: repo:.agents/bundles/specs/perf-headroom/spec.md
[^allocator]: repo:.agents/bundles/specs/perf-headroom/research/allocator-override_20261211.md
[^headroom]: repo:.agents/bundles/specs/perf-headroom/research/performance-headroom_20261211.md
[^exec]: repo:src/rs/vertebra-duckdb/src/exec.rs::query_rows_on_conn
[^inner]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner
[^sql]: repo:src/rs/vertebra-duckdb/src/sql.rs::is_read_only_sql
[^db-config]: repo:src/rs/vertebra-db/src/duckdb/mod.rs::DuckdbConfig
[^comparators]: repo:tools/benchmarks/adapters/sql/comparators.py::COMPARATOR_ALLOW_LIST
[^duckdb-bench]: repo:tools/benchmarks/adapters/sql/duckdb.py::capture_duckdb_report
[^ch01]: repo:.agents/bundles/specs/perf-headroom/chapters/ch01-bench-baseline/spec.md
[^duckdb-rs]: https://docs.rs/crate/duckdb/1.20001.0/source/src/cache.rs — also `statement.rs`, `raw_statement.rs`, `inner_connection.rs`, `error.rs`, and `lib.rs` in the same crate.
[^libduckdb]: https://crates.io/crates/libduckdb-sys/1.20001.0 — `duckdb.tar.gz`, DuckDB v2.0.1 sources named in section 1.2.
