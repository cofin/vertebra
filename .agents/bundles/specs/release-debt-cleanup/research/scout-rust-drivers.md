---
type: Research
title: "Cleanup Scout: Rust Driver Crates"
description: "Read-only scout audit of Rust Driver Crates for over-checking, indirection, dead paths, duplication, and layout debt."
status: draft
tags:
  - research
  - cleanup
---

# Cleanup Scout: Rust Driver Crates

Audit stopped early on the coordinator's instruction; sections I did not reach are marked "not audited". All paths are under src/rs/. Nothing was edited and no tests were run.

## 1. Scope stats

12 crates, 204 `.rs` files, 184K lines: about 129K production and 55K test (inline `#[cfg(test)]` modules plus `tests/`).

| crate | prod | test |
|---|---|---|
| vertebra-postgres | 55,427 | 33,828 |
| vertebra-oracle | 14,887 | 4,732 |
| vertebra-mysql | 9,643 | 1,664 |
| vertebra-resp | 8,118 | 398 |
| vertebra-spanner | 7,672 | 3,053 |
| vertebra-db | 7,186 | 3,059 |
| vertebra-mssql | 6,382 | 1,630 |
| vertebra-sqlite | 5,247 | 1,525 |
| vertebra-duckdb | 4,881 | 874 |
| vertebra-bigquery | 4,871 | 1,930 |
| vertebra-valkey | 3,221 | 2,189 |
| vertebra-redis | 1,640 | 434 |

Production-only grep counts:
- `.clone()`: 921 (not reviewed site by site)
- `.map_err(`: 1,727
- `.to_string()`: 2,023
- `.unwrap()`: 104, of which 90 in postgres
- `.expect(`: 163, of which 133 in postgres
- `#[allow(`: 104, of which 89 are `clippy::too_many_arguments` and 4 are `dead_code`
- `//` line comments: 171
- `panic!`/`unreachable!`: 26
- mutex poison recovery (`.lock().unwrap_or_else(PoisonError::into_inner)` and variants): 347
- mutex poison panic (`.expect("… poisoned")`): 73, all in postgres

## 2. Findings

| # | category | pattern | count | representative sites | class | est. net LOC removed |
|---|---|---|---|---|---|---|
| 1 | dup, intra-file | `PostgresConnection::query`, `query_with_row_sink`, `query_with_description` and `execute_cached_named_statement` repeat the same response loop; 150–165 identical lines per pair | 4 fns, 173–308 lines each | vertebra-postgres/src/session.rs:1591, :1834, :2142, :2669 | equivalent | ~450 |
| 2 | readability | `if let Err(err) = X { self.mark_closed(); return Err(err); }` written out by hand | 229 `mark_closed();` (session 128, portal 70, copy 23, pipeline 8) | session.rs:2011-2033, :2046-2049, :2062-2066 | equivalent | ~300 |
| 3 | unwrap/expect | `.lock().expect("SessionHandle lock poisoned")` panics on poison, while the same crate recovers from poison 84 times elsewhere | 73 in postgres, ~55 in session.rs | session.rs:3546, :4032, :4139, :5049, :6339 | behavior_change if unified to recover; equivalent if only wrapped in one `lock()` method | ~120 |
| 4 | unwrap | Bare `.lock().unwrap()` in replication; `getattr(..).unwrap().extract().unwrap()` on Python date/time objects, which can panic across FFI on a subclass | 45 + 34 | vertebra-postgres/src/replication/supervisor.rs:208, :298; replication/stream.rs:63; python_values.rs:403-405, :429-432 | behavior_change (panic becomes `PostgresError::Data`) | 0 |
| 5 | dead / compat alias | `Valkey* = Resp*` type aliases in vertebra-resp. `ValkeyStream` has zero uses; `ValkeyEngine` has 25 word hits, `ValkeyError` 35, `ValkeyConfigInner` 33 (repo-wide, definitions included) | 8 | vertebra-resp/src/error.rs:27, :152; client.rs:93; config.rs:37, :421; transport.rs:35; pubsub.rs:51, :257 | equivalent (Rust-internal rename) | ~10, plus ~90 renames |
| 6 | dead / compat alias | `ClientSession = SessionHandle` (grep: only its own definition and doc line); `TransactionStatus::FailedTransaction` (one caller, python_values.rs:1488); `RowBody = DataRowBody` (2 hits); twin accessors `is_unnamed_statement_valid` / `unnamed_statement_valid` (the latter has 0 callers); `had_ambient_for_portal`, an identity `const fn` with one caller (:5399) | 5 | session.rs:3911, :202, :918-925, :7163; extended.rs:20 | equivalent | ~25 |
| 7 | dead `pub` | Symbols whose name occurs exactly once across `src/`, `tools/`, `docs/` (word-count sweep; 7 spot-checked with `git grep -w -F`, each returned only the definition) | 52: postgres 20, mysql 11, resp 8, mssql 7, oracle 4, spanner 1, db 1 | session.rs:575 `with_command_deadline`, :6164 `copy_to_as`, :6249 `copy_from_as`; vertebra-mssql/src/codecs.rs:332-363 (3 fns); vertebra-mysql/src/client.rs:382 `decode_mysql_value`; vertebra-resp/src/transport.rs:491 `read_reply`; vertebra-oracle/src/client.rs:2538 `rollback_with_timeout` | equivalent | ~500 |
| 8 | cross-crate dup | Arrow IPC / VTBARROW frame decoding, same body with a different error type | 5 | vertebra-oracle/src/arrow.rs:562; vertebra-sqlite/src/arrow_bridge.rs:751; vertebra-mysql/src/arrow_ipc.rs:952; vertebra-spanner/src/arrow_ipc.rs:92; vertebra-mssql/src/bulk_load.rs:67 | behavior_change (minor): oracle errors on an empty payload, sqlite and mysql return an empty schema | ~250 |
| 9 | cross-crate dup | Python Arrow-source extraction (FFI, then bytes, bytearray, `read_bytes`, buffer). Oracle and sqlite are near line-identical | 6 | vertebra-oracle/src/client.rs:615; vertebra-sqlite/src/py_client.rs:38; vertebra-spanner/src/lib.rs:44; vertebra-mssql/src/lib.rs:75; vertebra-bigquery/src/lib.rs:139; vertebra-duckdb/src/lib.rs:2527 | behavior_change (minor): accepted source types differ, e.g. spanner lacks `read_bytes` | ~150 |
| 10 | cross-crate dup | Cursor glue: `ExecutingGuard` (bigquery and spanner byte-identical), `lock_state`, `rows_to_tuples`, PEP 249 getters. Spanner and bigquery `cursor.rs` share 447 of ~950 lines after name normalization | Guard ×6, `lock_state` ×3 (+2 methods), `rows_to_tuples` ×5 | vertebra-bigquery/src/cursor.rs:582, :310, :156; vertebra-spanner/src/cursor.rs:717, :386, :206; vertebra-mysql/src/cursor.rs:735; vertebra-sqlite/src/py_client.rs:1005; vertebra-oracle/src/cursor.rs:2206 | equivalent | ~400 |
| 11 | sync/async twins | Sync and Async pyclasses hand-duplicated. Oracle and duckdb clients already use a macro (`impl_oracle_client_pymethods!`, `impl_duckdb_client_pymethods!`); the rest do not | 4 redis/valkey client impls plus cursors in 5 crates | vertebra-redis/src/py_client.rs:249 vs :758 (identical method sets); vertebra-valkey/src/client.rs:149 vs :975; vertebra-oracle/src/cursor.rs:1725 vs :2305 (280 shared lines) | equivalent | ~800 |
| 12 | redis vs valkey | Two binding layers over one `RespEngine`: 25 shared commands implemented twice with different helpers (`py_to_redis_arg` vs `extract_bytes_arg`) and different Python signatures | 25 methods × 2 | redis py_client.rs:340-376 vs valkey client.rs:254-316; redis lib.rs:14-62 vs valkey lib.rs:17-37; drainer consts at py_client.rs:23 and valkey lib.rs:15 | behavior_change if signatures are unified; equivalent if only the bodies are shared | ~600 |
| 13 | cross-crate dup | Small utilities: `civil_from_days` ×3, savepoint-identifier validators ×4, `strip_leading_sql_comments` ×3, `next_<engine>_shm_name` ×5 next to a shared `next_shm_name` in vertebra-db/src/py_broker.rs:17, `*_COMPLETION_DRAINER_ATTR` ×10 | ~25 | vertebra-mysql/src/arrow_ipc.rs:201; vertebra-sqlite/src/arrow_bridge.rs:350; vertebra-spanner/src/arrow_ipc.rs:138; vertebra-oracle/src/client.rs:53, :931; vertebra-mssql/src/transport.rs:594 | equivalent, except savepoint rules, which differ per engine and stay per-engine | ~120 |
| 14 | cross-crate dup | Hand-rolled quote- and comment-aware SQL scanners per engine | ~10 | session.rs:7175; vertebra-oracle/src/client.rs:859; vertebra-spanner/src/codec.rs:1340-1393; vertebra-duckdb/src/lib.rs:1309, :1446; vertebra-mssql/src/broker.rs:194 | behavior_change risk (dialect quoting); needs a dialect-parameterized lexer | ~300 |
| 15 | test code in prod | `MySQLWireTestServer`, a 2,639-line fake server, compiled into the release `_mysql` extension with no feature gate. `loopback.rs` is one of two files using `rsa`/`sha1` | 1 | vertebra-mysql/src/loopback.rs:1; lib.rs:9, :38, :295; Cargo.toml (`[features]` holds only `extension-module`) | behavior_change: 5 Python test files and `_mysql.pyi` import it | 0 from source; smaller wheel |
| 16 | naming | pyclass struct names split between `PySync*`/`PyAsync*` (postgres, spanner, mssql, bigquery) and `Sync*`/`Async*` (oracle, mysql, sqlite, duckdb, redis, valkey). Rust file names also differ: `py_client.rs` vs `client.rs` | 4 crates vs 6 | vertebra-spanner/src/cursor.rs:532; vertebra-mssql/src/cursor.rs:266; vertebra-mysql/src/cursor.rs:536 | equivalent, provided the pyclass `name=` is unchanged (not verified) | 0 |
| 17 | `#[allow]` | `dead_code` on `SessionAccess`, although all 6 variants are constructed (16/5/2/5/1/2 hits), and on an unread serde field | 2 | session.rs:3255; vertebra-postgres/src/cloud/alloydb.rs:26 | equivalent | ~3 |
| 18 | verbose errors | `SqliteClientError::Data { message, code: None, sqlstate: Some("22000") }` literals instead of a constructor | 48 `code: None,` | vertebra-sqlite/src/py_client.rs:41-45, :66-70; arrow_bridge.rs:760-778 | equivalent | ~150 |

Not audited:
- `.clone()` necessity, across all 921 sites.
- The 89 `too_many_arguments` allows, beyond locating them (oracle pool.rs 12, spanner lib.rs 9, bigquery lib.rs 9).
- Stale docstring wording; 6 history-word hits were counted but not read.
- Postgres `sync_client.rs` vs `async_client.rs` twin similarity.
- vertebra-db internals (`connection.rs`, `dialer.rs`, `broker_capsule.rs`).
- Test-quality items; category 5 is out of scope for a Rust production scope.

## 3. File organization

- **vertebra-postgres/src/session.rs (7,416 lines)** becomes `session/`:
  - `deadline.rs` (:54-190)
  - `connection.rs` (`PostgresConnection` state and accessors, :392-1045)
  - `connection_tx.rs` (:1046-1453)
  - `connection_query.rs` (:1454-2882, after finding 1)
  - `connection_copy.rs` (:2883-3182)
  - `state.rs` (`SessionInner`, guards and leases, :3197-3900)
  - `handle.rs` (`SessionHandle`, :3904-6460; `run_cancellable_operation` at :4815 runs ~426 lines)
  - `connect.rs` (:6647-7160)
  - `copy_sql.rs` (:7175-7325)
- **vertebra-postgres/src/arrow.rs (6,286 lines)** has a clean seam at :2653. Becomes `arrow/`:
  - `schema.rs` (:57-460)
  - `builder.rs` (:461-2315)
  - `ipc_writer.rs` (:2316-2652)
  - `import/plan.rs` (:2653-3237 and :4466-5360)
  - `import/encoder.rs` (:3238-4465)
  - `import/extract.rs` (:5360-6286)
- **vertebra-postgres/src/portal.rs (3,318 lines)**: `portal/row.rs` (:38-1017), `arrow_select.rs` (:1018-1704), `arrow_stream.rs` (:1705-2569), `arrow_async.rs` (:2570-3318).
- **vertebra-postgres/src/copy.rs (3,164 lines)**: `copy/binary.rs` (:57-700), `copy_out.rs` (:739-1136), `copy_in.rs` (:1137-2569), `arrow_target.rs` (:2570-2758). The `impl SessionHandle` block at :2759 moves to `session/handle.rs`.
- **vertebra-oracle/src/cursor.rs (5,115 lines; production ends at :2801, the remaining ~2,300 are inline tests)**:
  - `cursor/binds.rs` (:34-1040)
  - `reply.rs` (:1041-1361)
  - `callable.rs` (:1362-1685)
  - `sync.rs` and `asynch.rs` (:1686-2795)
  - `tests.rs`
- **vertebra-oracle/src/client.rs (4,259 lines)**: `client/extract.rs` (:403-740), `sql_facts.rs` (:822-1038), `worker.rs` (`WorkerSession` and `OracleWorkerHandle`, :1039-2638), `py.rs` (:2639-3814).
- **vertebra-duckdb/src/lib.rs (4,750 lines)**:
  - `inner.rs` (:56-1267)
  - `sql.rs` (:1268-1676)
  - `exec.rs` (:1677-2275)
  - `values.rs` (:2276-2755)
  - `client.rs` (:2787-3525)
  - `broker.rs` (:3526-3890)
  - `lib.rs` keeps the module init at :3891
- **vertebra-sqlite/src/py_client.rs (2,309 lines)**: `broker.rs` (:88-474), `cursor.rs` (:578-1264), `client.rs` (:1265-2159).
- **vertebra-spanner/src/lib.rs and vertebra-mssql/src/lib.rs**: move the client pyclasses out so `lib.rs` is module registration only; this matches mysql and oracle.

## 4. Keep list

- **`//` comments (171)**: mostly `// SAFETY:` (36 in vertebra-db/src/broker_capsule.rs) and error-code glosses (vertebra-mssql/src/errors.rs:163-189). Rust comments are allowed per FP-RT-02.
- **`unsafe` (100, 82 in vertebra-db)**: capsule and Arrow FFI boundary.
- **`mark_closed()` on protocol decode errors**: legitimate wire-boundary handling. Only the spelling is noisy (finding 2).
- **RAII `.expect("… armed")` on `Option::take` in guards** (session.rs:6657-6689, :7094-7131): real invariants.
- **`_assert_client_send_sync` / `_assert_session_future_send` with `allow(dead_code)`** (vertebra-mssql/src/client.rs:391, transport.rs:648): compile-time assertions.
- **`#[allow(deprecated)]` at vertebra-bigquery/src/arrow_ipc.rs:57**: upstream SDK API.
- **Per-engine savepoint identifier rules and error-code mapping tables**: genuinely dialect-specific.
- **`validate_set_options` in redis** (py_client.rs:26): user-input validation. Valkey lacks it, which is a parity gap, not slop.
- **One `*_COMPLETION_DRAINER_ATTR` per extension**: each cdylib needs its own drainer. Only the spelling could be macro-generated.
- **Shared vertebra-db pieces** (`BufferedCursorState`, `build_description_7tuple`, `resolve_db_exceptions`, `BrokerPoolRegistry`): already adopted by 6-9 crates and the right home for findings 8-10.

## 5. Proposed tasks

Check commands follow the brief's suggested form; none were run, so the under-60s budget is unconfirmed.

1. **Delete dead `pub` items and compat aliases** (findings 5, 6, 7, 17).
   - Files: `vertebra-{postgres,mysql,resp,mssql,oracle,spanner,db}/src/**`.
   - Size: ~700 LOC.
   - Tests: each crate's `tests/`.
   - Check: `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres -p vertebra-resp -p vertebra-mysql -p vertebra-mssql --all-targets`.
2. **Collapse the postgres query response loop and `mark_closed` boilerplate** (findings 1, 2).
   - Files: `vertebra-postgres/src/{session,portal,copy,pipeline}.rs`.
   - Size: ~1,500 LOC touched.
   - Tests: `vertebra-postgres/tests/postgres_*wire_tests.rs`.
   - Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_copy_wire_tests`.
3. **One poison policy and lock helper in postgres; remove FFI-path unwraps** (findings 3, 4).
   - Files: `vertebra-postgres/src/{session,pool,python_values}.rs`, `replication/{supervisor,stream,feedback}.rs`.
   - Size: ~250 LOC.
   - Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --lib`.
4. **Split oversize postgres files** (session, arrow, portal, copy) per section 3.
   - Pure moves; do after tasks 1-3.
   - Size: ~20K LOC moved.
   - Tests: `postgres_arrow_tests.rs`, `postgres_arrow_import_tests.rs`.
   - Check: `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets`.
5. **Hoist Arrow input decode and extraction into vertebra-db** (findings 8, 9, plus `civil_from_days` and the shm-name wrappers from 13).
   - Files: `vertebra-db/src/arrow_ffi.rs` and the six drivers.
   - Size: ~600 LOC.
   - Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-sqlite`.
6. **Shared cursor guard and state helpers in `vertebra-db::py_cursor`** (finding 10).
   - Files: `vertebra-{bigquery,spanner,mysql,mssql,oracle,sqlite,duckdb}/src/cursor.rs` (sqlite: `py_client.rs`).
   - Size: ~600 LOC.
   - Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db -p vertebra-bigquery -p vertebra-spanner`.
7. **Unify redis and valkey bindings over vertebra-resp** (findings 11, 12).
   - Files: `vertebra-redis/src/**`, `vertebra-valkey/src/**`, `vertebra-resp/src/client.rs`.
   - Size: ~1,500 LOC.
   - Tests: `vertebra-valkey/tests/valkey_client.rs`.
   - Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-valkey -p vertebra-redis`.
8. **Split the oracle, duckdb and sqlite monoliths and macro-ize sync/async cursor twins** (section 3, finding 11).
   - Size: ~12K LOC moved.
   - Check: `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb -p vertebra-sqlite`, and `-p vertebra-oracle --lib`.
9. **Feature-gate `MySQLWireTestServer`** (finding 15).
   - Files: `vertebra-mysql/{Cargo.toml,src/lib.rs,src/loopback.rs}`, `src/py/vertebra/_mysql.pyi`, Makefile dev build.
   - Check: `uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py -q --tb=short`.
10. **Normalize pyclass struct and file naming; sqlite error constructors** (findings 16, 18).
    - Size: ~300 LOC.
    - Check: `cargo check` on the 4 `Py*` crates, plus stubtest.

## 6. Risks

- **Hot paths**: findings 1 and 2 touch the postgres row-decode loop. The shared loop must stay monomorphized (closure or generic sink, no `dyn`); confirm with `make postgres-bench-check`.
- **Poison policy (finding 3)**: switching from panic to recover changes failure semantics after a panicked holder. Needs an owner decision.
- **Python-visible API**:
  - Finding 12: redis `delete(keys)` vs valkey `delete(*keys)`, and valkey's keyword-only `set` options.
  - `redis_hash_slot` has 17 Python-side hits and `valkey_hash_slot` has 9; I did not check whether either can go.
  - Findings 15 and 16 touch `.pyi` stubs and the 13-extension stubtest gate.
  - Finding 15 breaks 5 Python test modules unless the dev build enables the feature.
- **Dead-`pub` sweep (finding 7)**: it is a word-count heuristic over `src/`, `tools/`, `docs/`. It would miss macro-generated call sites, so compile each crate with `--all-targets` (benches included) before deleting. The 9 `CAP_*` constants in vertebra-mysql/src/protocol.rs:14-26 are protocol documentation and may be worth keeping.
- **Behavior differences hidden in "duplicates"**: finding 8 (empty-payload handling) and finding 9 (accepted source types) need a decision on which behavior wins.
- **SQL scanner consolidation (finding 14)**: highest regression risk; recommend deferring or limiting it to `strip_leading_sql_comments`.
- **Wheel isolation**: anything moved into vertebra-db must stay behind its existing features (`pyo3`, `arrow-ffi`, `arrow-shm`) so redis and valkey wheels do not pull in Arrow. Verify with the `*-wheel-check` targets.

Confidence: high on counts and cited sites; medium on LOC estimates.
