---
type: Task
id: "perf-headroom:ch02:t01"
chapter_id: ch02-duckdb-statement-reuse
title: Pin statement results across schema, transaction, and savepoint changes
description: Add Rust tests that run one statement text repeatedly around ALTER, DROP and CREATE, transactions, errors, multi-statement text, schema switches including EXPLAIN ANALYZE SET, savepoint replay, and whitespace-padded SQL, and pass on the current prepare-every-call code.
status: stable
state: pending
priority: P1
verification_strategy: characterization
worksheet_format: compact
depends_on: []
read_set:
  - src/rs/vertebra-duckdb/src/inner.rs
  - src/rs/vertebra-duckdb/src/exec.rs
  - src/rs/vertebra-duckdb/src/errors.rs
  - .agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
files:
  - src/rs/vertebra-duckdb/src/inner.rs
tests:
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_after_alter_table
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_after_drop_and_create
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_across_transactions
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_after_error
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_with_multiple_statements
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_statement_rerun_after_schema_switch
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_savepoint_replay_after_schema_switch
  - src/rs/vertebra-duckdb/src/inner.rs::tests::test_error_text_for_padded_sql
estimated_loc: 250
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: chapter
    resource: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
    title: "Verified engine behaviour and the cache invalidation rule set"
  - id: inner-tests
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::tests
    title: "make_pool and run helpers and existing pool tests"
  - id: run-statement
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::run_statement
    title: "Row-or-execute dispatch used by cursors"
  - id: savepoint
    resource: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::rollback_to_savepoint_tx
    title: "Savepoint rollback that replays the journal, SET statements included"
  - id: from-duckdb
    resource: repo:src/rs/vertebra-duckdb/src/errors.rs::DuckDBClientError::from_duckdb
    title: "Error class mapping"
tags: [duckdb, tests, prepared-statements]
---

# Pin statement results across schema, transaction, and savepoint changes

## Goal

Pin today's results and errors for repeated statement texts, so ch02:t02 and ch02:t03 can change how statements are prepared and cached without changing behaviour. Every test passes on the current code. Two of them pin the cases where a careless cache would write rows to the wrong schema: text whose first keyword is read-only but which switches schema (`SELECT 1; SET schema = 's1'` and `EXPLAIN ANALYZE SET schema = 's1'`), and savepoint replay across a schema switch. ch02:t11 adds the Arrow-load, rollback, and cache-off parity tests.[^chapter]

## Tests

All tests live in `inner.rs` `mod tests` and use `make_pool(1)`, so every statement, read-only text included, runs on one worker connection.[^inner-tests] They call `run`, `pool.execute_sql` where the text must take the execute path, or `pool.run_statement` directly when an error is expected.[^run-statement] Errors are compared by variant and `to_string()`; add a private `fn run_err(pool, sql, params) -> DuckDBClientError` beside `run`. Add a private `fn values_in(pool, table) -> Vec<i32>` that runs `SELECT v FROM <table> ORDER BY v` and returns the values; the schema assertions use it with qualified names such as `s1.t`.

| Test | Steps | Asserts |
| --- | --- | --- |
| `test_statement_rerun_after_alter_table` | Create `t(id INTEGER, v INTEGER)`, insert one row. Run `S = "SELECT * FROM t"` and `query_arrow_payload(S, Empty, 1024, 1_000_000, ..)`. Run `ALTER TABLE t ADD COLUMN w VARCHAR`. Run both again. Run `"INSERT INTO t VALUES (?, ?)"` with two values. | Columns go from `[id, v]` to `[id, v, w]` on the row and `Inline.columns` paths. The two-value insert after `ALTER` fails with the same variant and text as the same insert on a fresh `make_pool(1)` with the altered table. |
| `test_statement_rerun_after_drop_and_create` | Create `t(id INTEGER, v INTEGER)`, insert `(1, 10)`. Run `Q = "SELECT v FROM t WHERE id = ?"` with `1`. Drop `t`; run `Q`. Create `t(id INTEGER, v VARCHAR)`, insert `(1, 'x')`; run `Q`. | First run: `Int(10)`. After `DROP`: `Programming`, same text as `Q` on a fresh pool with no `t`. After `CREATE`: `Text("x")`. |
| `test_statement_rerun_across_transactions` | `BEGIN`; create `tx_t(id INTEGER)`; run `"INSERT INTO tx_t VALUES (?)"` with `1`; run `"SELECT count(*) FROM tx_t"`; `ROLLBACK`. Run the same `SELECT`. Then `BEGIN`; create `tx_t`; insert `2`; `COMMIT`; run the same `SELECT` and insert again. | Inside: count `1`. After `ROLLBACK`: `Programming`, text naming `tx_t`. After `COMMIT`: count `1`, then insert rowcount `1` and count `2`. |
| `test_statement_rerun_after_error` | Create `e(id INTEGER PRIMARY KEY)`. Run `I = "INSERT INTO e VALUES (?)"` with `1`, then `1`, then `2`. Run `"SELECT ? AS v"` with `Int(5)`, then `Text("a")`. | Second insert: `Integrity`. Third: rowcount `1`. `SELECT ?` returns `Int(5)` then `Text("a")`. |
| `test_statement_rerun_with_multiple_statements` | Create `m(id INTEGER)`. Run `"DELETE FROM m; INSERT INTO m VALUES (?)"` with `1`, then with `2`. Count rows after each. | Count is `1` after each run, and the remaining id is the latest value. |
| `test_statement_rerun_after_schema_switch` | Create schemas `s1`, `s2`, each with `t(v INTEGER)`; insert `1` into `s1.t`, `2` into `s2.t`. `SET schema = 's1'`; run `"SELECT v FROM t"` and `I = "INSERT INTO t VALUES (?)"` with `10`. `SET schema = 's2'`; run both again with `20`. Then `pool.execute_sql("SELECT 1; SET schema = 's1'", Empty, ..)`; run `I` with `30` and the `SELECT` again. Then `SET schema = 's2'`; run `I` with `40`. Then run `EXPLAIN ANALYZE SET schema = 's1'` through `run`; run `I` with `50`. | First `SELECT`: `[1]`; second: `[2]`; third: `[1, 10, 30]` in any order. `s1.t` holds `{1, 10, 30, 50}` and `s2.t` holds `{2, 20, 40}`. |
| `test_savepoint_replay_after_schema_switch` | Create schemas `s1`, `s2`, each with an empty `t(v INTEGER)`. `BEGIN`; `SET schema = 's1'`; run `I` with `1`; `SAVEPOINT a`; `SET schema = 's2'`; run `I` with `2`; `ROLLBACK TO SAVEPOINT a`; run `I` with `3`; `COMMIT`.[^savepoint] | `s1.t` holds `{1, 3}` and `s2.t` is empty. `SELECT current_schema()` returns `s1`. |
| `test_error_text_for_padded_sql` | Run `"  SELEC 1  "` through `run_err`; open `Connection::open_in_memory()` and call `prepare("  SELEC 1  ")`. Then create `p(id INTEGER, v INTEGER)`; run `P = "  SELECT v FROM p WHERE id = ?  "` with `1`; drop `p`; run `P` through `run_err`. Run `P` through `run_err` on a fresh `make_pool(1)` with no `p`. | The prepare error has the same variant and `to_string()` as `DuckDBClientError::from_duckdb` of the raw error.[^from-duckdb] The two errors for `P` have the same variant and `to_string()`, including the `LINE 1:` excerpt. |

## Steps

1. Add `run_err`, the table-reading helper, and the eight tests.
2. Run the Verification block and confirm every test passes on the unchanged production code.
3. Run the chapter check.

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo test -p vertebra-duckdb -q -- statement_rerun savepoint_replay_after error_text_for_padded)
```

No production code changes, so no rebuild is needed.

## Done When

- All eight tests pass on the parent commit's production code.
- No production code changes.

[^chapter]: repo:.agents/bundles/specs/perf-headroom/chapters/ch02-duckdb-statement-reuse/spec.md
[^inner-tests]: repo:src/rs/vertebra-duckdb/src/inner.rs::tests
[^run-statement]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::run_statement
[^savepoint]: repo:src/rs/vertebra-duckdb/src/inner.rs::DuckDBInner::rollback_to_savepoint_tx
[^from-duckdb]: repo:src/rs/vertebra-duckdb/src/errors.rs::DuckDBClientError::from_duckdb
