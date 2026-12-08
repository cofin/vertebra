# Planner Notes: ch09-rust-drivers

## Files Written

- `chapters/ch09-rust-drivers/spec.md`
- `chapters/ch09-rust-drivers/tasks/t01-resp-aliases-and-dead-items.md` through `t34-docs-and-knowledge-sync.md` (34 worksheets)

## Task Summaries

- `t01` — Delete the eight `Valkey*` aliases in `vertebra-resp` and seven scan-confirmed dead resp items; rename users in `vertebra-valkey`.
- `t02` — Delete `ClientSession`, `FailedTransaction`, `RowBody`, `unnamed_statement_valid`, `had_ambient_for_portal`, two `dead_code` allows, and 19 scan-confirmed dead Postgres `pub` items.
- `t03` — Delete 13 scan-confirmed dead `pub` items in mysql, mssql, oracle, spanner, and db; keep `CAP_*` and the `OracleOutBindVar` setters.
- `t04` — Add `PostgresConnection::close_on_err` and replace the mark-then-return blocks in `session.rs`.
- `t05` — Apply `close_on_err` in `portal.rs`, `copy.rs`, and `pipeline.rs`.
- `t06` — Collapse the four Postgres response loops into one generic method and cache `codec_ctx: Arc<CodecContext>` on `PostgresConnection`, gated with real `cargo bench -p vertebra-postgres --bench postgres_native`.
- `t07` — Route `session.rs` and `pool.rs` lock calls through one helper per type; the panic stays until `t30`.
- `t08` — Map Python attribute read failures in `extract_pg_value` to `PostgresError::Data`, fast-path exact `PyDate`/`PyTime`/`PyDateTime` via `PyDateAccess`/`PyTimeAccess`, and intern subclass attribute names.
- `t09` — Hoist Arrow IPC and `VTBARROW` decode into `vertebra-db` under `arrow-ffi`; `arrow-ipc` becomes an optional dependency.
- `t10` — Add `vertebra_db::py_bytes` (`copy_bytes_like`, `copy_contiguous_buffer`) and use it in six extractors.
- `t11` — Dedupe `civil_from_days`, the shm-name wrappers, and byte-identical `strip_leading_sql_comments` bodies.
- `t12` — Add `lock_state`, a non-attaching `BufferedExecutingGuard` (MySQL, Oracle), and an attaching `AttachingExecutingGuard` (BigQuery, Spanner) to `vertebra_db::py_cursor`; DuckDB and SQLite keep local guards.
- `t13` — Hoist `rows_to_tuples` and the Spanner and BigQuery getter bodies.
- `t14` — Share Oracle sync and async cursor members through `OracleCursorCore`.
- `t15` — Measure and share cursor twin members in mysql, mssql, spanner, and bigquery.
- `t16` — Add `SqliteClientError::data` constructors.
- `t17` — Drop the `Py` struct prefix in spanner, mssql, and bigquery.
- `t18` — Drop the `Py` struct prefix in postgres.
- `t19` — Extract 7 measured non-I/O duplicated blocks (~170 LOC) shared by Postgres `sync_client.rs` and `async_client.rs`.
- `t20` — Cut concrete debt in `vertebra-db` `connection.rs`, `dialer.rs`, `broker_capsule.rs`, and `py_cursor.rs` (ordered after `t13`).
- `t21` — Cut concrete `too_many_arguments`, clone, and twin-wrapper debt in `oracle/pool.rs`, `spanner/lib.rs`, `bigquery/lib.rs`, `sqlite/value.rs`, and `duckdb/lib.rs` (history-words sweep confirmed 0 dead shims).
- `t22` — Split Postgres `session.rs` into `session/`.
- `t23` — Split Postgres `arrow.rs` into `arrow/`.
- `t24` — Split Postgres `portal.rs` and `copy.rs`.
- `t25` — Split Oracle `cursor.rs` into `cursor/`.
- `t26` — Split Oracle `client.rs` into `client/`.
- `t27` — Split DuckDB `lib.rs` into modules.
- `t28` — Split SQLite `py_client.rs` into modules.
- `t29` — Move Spanner and MSSQL pyclasses out of `lib.rs` into `py_client.rs`.
- `t30` — Approved (PA-22): Postgres poison recovery everywhere, including replication `.lock().unwrap()`.
- `t31` — Approved (PA-24): shared RESP command bodies in `vertebra-resp/src/py_commands.rs`; Redis moves onto them.
- `t32` — Approved (PA-24): Valkey moves onto the shared bodies.
- `t33` — Approved (PA-25): `test-server` Cargo feature gates `MySQLWireTestServer`; every develop and CI dev-profile build enables it, release wheels omit it, and `_mysql.pyi` stays unchanged.
- `t34` — Sync six knowledge chapters and add the internal `CHANGELOG.md` entry.

## Root Spec Issues

- `t33` (PA-25) edits MySQL lines in `Makefile` (`dev`, `build`, a new `dev-ext` branch, `rs-test`, `mysql-test`, and the three Clippy lines) and `tools/scripts/build_ci_wheels.py::_maturin_build_command`, plus one assertion in `src/py/tests/unit/build/test_packaging_and_pgo.py`. The root ordering table covers the `Makefile` lines; it should also name `build_ci_wheels.py` and that test so ch12 and ch11 keep the flag.
- The plan-time dead-item scans (`-- src tools docs .agents`) over all twelve driver crates find no dead item named in a knowledge chapter or `docs/`.
- PA-22 lists `ch08` and `ch09`. This chapter applies it only inside `vertebra-postgres`. The other driver crates already recover from poison (347 sites), so no other driver task is needed.
- `t08` changes a panic on a broken `date`/`time` subclass into `PostgresError::Data`. It is classed `behavior_change`, internal, because a panic is not a documented error. If the owner treats it as public, it needs a new register row.
- Root section 3 has no row for this chapter's six knowledge chapters under `.agents/bundles/knowledge/domains/data/`. `t34` owns them; the root table could add one row.

## Open Questions

- `_mysql.pyi` keeps `MySQLWireTestServer` after PA-25, so a release-wheel user sees a stub for a class the wheel lacks. Stubtest never runs against release wheels, so no gate fails.
- The settled decision "no code generation" is read here as "no new `macro_rules!`". Existing `impl_oracle_client_pymethods!` and `impl_duckdb_client_pymethods!` stay. If in-language macros are allowed, `t14`, `t15`, and `t19` could remove more lines.
- Fast-gate timings are unmeasured. The `cargo check --all-targets` lines assume a warm `src/rs/target`.

## Execution Notes

- **`t06` (`session.rs` line delta):** All 4 extended response loops (totaling 439 lines on disk vs the scout's ~640-line estimate) are unified in `drive_extended_response_loop` with zero `&mut dyn` and cached `Arc<CodecContext>` across all 20 hot sites (`-101` production lines + `+77` lines for the new `ParameterStatus` refresh unit test).
- **`t11` (`next_mysql_shm_name` & `strip_leading_sql_comments`):** `vertebra-mysql/src/arrow_ipc.rs::next_mysql_shm_name` is a `#[pyo3::pyfunction]` declared in `src/py/vertebra/_mysql.pyi`, so internal callers switched to `next_shm_name(MYSQL_SHM_PREFIX, MYSQL_SHM_SEP)` while retaining the 1-line `#[pyfunction]` delegate for stubtest parity. For `strip_leading_sql_comments`, BigQuery merged onto `vertebra_db::sql_text::strip_leading_sql_comments`; MySQL (strips `#...\n` comments and handles `"/*/"`) and Oracle (trims trailing whitespace and preserves unterminated `/*`) stayed local per dialect-divergence contract.
- **`t24` (`session/copy.rs`):** Moved `impl SessionHandle` from `copy.rs` into `session/copy.rs` (420 lines) instead of appending to `session/handle.rs` (2,412 lines) to keep every `session/*.rs` file below the 2,600-line ceiling.
- **`t30` (`pool::tests::poisoned_pool_lock_recovers_for_checkout`):** Placed in `pool.rs` under `#[cfg(test)]` so `PostgresPool.inner` remains private without widening visibility to `pub`.
- **`t12` review remediation (`Q-01`):** Switched `AsyncBigQueryCursor` and `AsyncSpannerCursor` onto non-attaching `BufferedExecutingGuard<CursorState>` and removed `AttachingExecutingGuard` from `vertebra-db::py_cursor` so cancelling a Tokio-spawned cursor future never calls `Python::attach` on a Tokio worker thread.
