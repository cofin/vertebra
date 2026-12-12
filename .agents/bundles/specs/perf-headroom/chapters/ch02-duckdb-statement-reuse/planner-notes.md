# ch02-duckdb-statement-reuse Planner Notes

## Files Written

- `spec.md`
- `tasks/t01-pin-statement-behaviour.md`
- `tasks/t02-cache-invalidation.md`
- `tasks/t03-prepared-statement-reuse.md`
- `tasks/t04-statement-cache-capacity.md`
- `tasks/t05-statement-cache-size.md`
- `tasks/t06-driver-statement-cache-size.md`
- `tasks/t07-open-pool-benchmark.md`
- `tasks/t08-bootstrap-default-skip.md`
- `tasks/t09-allow-list-decision.md`
- `tasks/t10-knowledge-sync.md`
- `tasks/t11-cache-off-parity.md`

## Task Summaries

- t01: eight Rust tests pin repeated-statement results and errors around ALTER, DROP and CREATE, transactions, errors, multi-statement text, schema switches (including `SELECT 1; SET schema = ...` and `EXPLAIN ANALYZE SET schema = ...`), savepoint replay across a schema switch, and padded SQL. They pass on today's code.
- t11: three Rust tests pin an Arrow load that creates a table under a two-database search path, a rolled-back `ATTACH`, and `test_cache_off_parity`, a scripted lockstep run of every known state-changing statement kind against a cached and a cache-off pool. They pass on today's code. Runs after t01 and before t02.
- t02: `reuse_prepared` and `clears_prepared_statements` facts, with clearing as the default and a `SELECT`, `WITH`, `FROM`, `VALUES` allow-list; a per-pool epoch that each worker checks under its connection lock and that increases inside the worker closure after cache-clearing text, every savepoint replay, `ROLLBACK`, failed `COMMIT`, and Arrow bulk load. Arrow entry points use the cached facts. Nothing is cached yet.
- t03: `prepare_cached` on all four execution paths; the execute paths cache only mutating text that returns no rows; savepoint replay stays uncached; results are retained only under 256 rows and 64 KiB, with a test-only kept/discarded counter. Measured with the keep-or-revert rule.
- t04: per-pool capacity, default 256; capacity 0 takes `conn.prepare` everywhere, and the differential test's reference pool uses it.
- t05: native `statement_cache_size=256` keyword and stubs.
- t06: `DuckDBConfig.statement_cache_size` reaches the native client; docstring says per pooled connection.
- t07: `open_pool` benchmark case, listed as comparator-less.
- t08: skip `SET parquet_metadata_cache = false` and `SET enable_http_metadata_cache = false` unless `config` names them; a `duckdb_settings()` comparison proves final settings are unchanged, with a closed exclusion set. Open time is measured.
- t09: five-round comparator check; remove each entry unless `point_select_1` alone fails with a five-round median ratio above 1.0, which keeps the fixed "Cause not isolated" reason. Any other failure blocks the task.
- t10: knowledge rows and bullets.

## Root Spec Issues

- The chapter reads "reused" in R2.1 as the `reuse_prepared` fact, so a single `INSERT ... RETURNING` run through `execute`, which that path does not cache, does not clear either.
- `Connection::prepare` in duckdb 1.20001.0 runs every statement of multi-statement text but the last. `Error::MultipleStatement` is never constructed, so the fallback branch in `execute_statement_on_conn` cannot be reached.
- The Python-reported bootstrap list says `SET http_keep_alive`, but the native pool runs `SET httpfs_connection_caching`. Left as is.
- R2.3's projection holds only for unparameterized cases. `point_select_1` may stay behind the wheel; the cause is not isolated, since the wheel also re-plans `SELECT ?` on every call.

## Open Questions

- Whether to verify the `httpfs_connection_caching` default empirically in a later spec, so that its `SET` can also be skipped.
