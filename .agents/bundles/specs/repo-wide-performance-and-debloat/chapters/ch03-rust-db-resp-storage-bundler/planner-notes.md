# Planner Notes: ch03-rust-db-resp-storage-bundler

## Files Written

- `spec.md`
- `tasks/t01-vertebra-db-shared-primitives-and-dev-profile.md`
- `tasks/t02-sql-brokers-r1-consolidation.md`
- `tasks/t03-sql-arrow-civil-errors-r2-r3.md`
- `tasks/t04-sql-cursors-r4-and-pylist-hydration.md`
- `tasks/t05-sql-wire-query-and-monomorphic-encode.md`
- `tasks/t06-resp-redis-valkey-perf-and-dedup.md`
- `tasks/t07-storage-signing-parallel-crc32c-toctou.md`
- `tasks/t08-bundler-oxc-single-pass-utf8-ssr.md`
- `tasks/t09-mongodb-cursor-bson-capi-dedup.md`

## Task Summaries

- `ch03:t01`: Adds `[profile.dev.package.libduckdb-sys]`/`libsqlite3-sys` `opt-level = 3` and builds all shared `vertebra-db` primitives (`StructHydrationPlan` weakref cache, `names_to_py_list`, monomorphized `wire_encode` + hoisted `WireQuery`, `PyOnceLock` Arrow capsule, `GenericBrokerEngine<D: BrokerDialect>`, `arrow_shm`/`civil`/`py_errors`, and R4 cursor macros).
- `ch03:t02`: Migrates all 8 duplicated pinned-slot SQL broker backends (`sqlite`, `duckdb`, `mssql`, `db2`, `sybase` `broker.rs` + `postgres`, `mysql`, `oracle` `lib.rs`) to `GenericBrokerEngine<D: BrokerDialect>` (`-5.2k–6.4k` prod LOC).
- `ch03:t03`: Consolidates R2 Arrow/civil and R3 SQLSTATE/GCP error handling across 11 SQL crates (`-550–1,100` prod LOC) and replaces `vertebra-oracle/src/dialer.rs`'s per-dial Tokio runtime and throwaway `GcpTokenCache`.
- `ch03:t04`: Adopts R4 declarative cursor `#[pymethods]` macros across 11 SQL cursor families (`-1.0k–1.8k` prod LOC) and switches `vertebra-postgres` and `vertebra-duckdb` cursors to zero-clone `StructHydrationPlan` hydration and `PyList` column names.
- `ch03:t05`: Migrates `postgres`, `sqlite`, and `duckdb` onto monomorphized `RowWireEncoder::encode_row_into`, hoisted `WireQuery`, and `PyList` client column names, and enables native `WireQuery` wire projections across the remaining 8 Rust SQL crates (`mysql`, `mssql`, `oracle`, `db2`, `sybase`, `bigquery`, `spanner`, `databricks`).
- `ch03:t06`: Wraps `ClusterTopology` in `Arc`, removes L1 cache-hit idle-pool draining, eliminates `format!`/scalar `find_crlf`/`write_buf.split()` allocations in `vertebra-resp`, and shares PyO3 client/pipeline/pubsub macros across `vertebra-redis` and `vertebra-valkey` (`-1.95k–2.9k` prod LOC).
- `ch03:t07`: Caches parsed RSA `SigningKey`/`VerifyingKey` for OCI and GCS V4, parallelizes `get_ranges` and `write_chunk`, adds runtime-dispatched hardware CRC32C (`std::arch`), closes conditional multipart TOCTOU, and deduplicates `vertebra-storage` (`-550–850` prod LOC).
- `ch03:t08`: Fixes O(N^2) bundle newline scanning, switches to single-pass Oxc parsing with `oxc_ast_visit`, caches `tsconfig.json`/`package.json` reads, fixes `declarations.rs` UTF-8 slice panic and `css.rs` UTF-8/`calc()` corruption, and upgrades `SSRPool` cache to `RwLock` (`-1.55k–1.95k` prod LOC).
- `ch03:t09`: Moves `socket_timeout_ms` from per-document to batch boundaries in `vertebra-mongodb/src/cursor.rs`, adds direct BSON buffer encoding with `PyDateTime` C-API, and deduplicates sync/async client/cursor/BSON wrappers (`-850–1,200` prod LOC).

## Root Spec Issues

- **In-place `.pyi` method stubs for newly exposed `WireQuery` methods (`ch03:t05` -> `ch05`)**: Adding `fetch_json_bytes`, `fetch_msgpack_bytes`, and `fetch_raw_json_value` to the 8 remaining Rust SQL crates (`mysql`, `mssql`, `oracle`, `db2`, `sybase`, `bigquery`, `spanner`, `databricks`) requires matching in-place method declarations in their companion `.pyi` files before `/flow finish` runs `stubtest`. Because sibling branch `refactor/relocate-native-extensions-and-pyprojects` owns companion `.pyi` locations and `module-name` paths, `ch03:t05` intentionally leaves `.pyi` paths untouched; post-rebase in-place method signatures should be synchronized when `ch05` wires Python SQLSpec adapters to those methods.
- **9th SQL engine clarification**: Root `spec.md` describes hoisting `WireQuery` across 9 remaining SQL engines (beyond `postgres`, `sqlite`, `duckdb`). Eight are Rust SQL crates (`mysql`, `mssql`, `oracle`, `db2`, `sybase`, `bigquery`, `spanner`, `databricks`) handled in `ch03:t05`; the ninth SQLSpec engine (`DataFusion`) uses `vertebra-py/src/db/arrow_wire.rs` owned by `ch02`/`ch05`.

## Open Questions

- None. All required utility crates (`itoa 1.0.19`, `ryu 1.0.23`, `memchr 2.8.4`, `oxc_ast_visit 0.155.0`) are already present in `src/rs/Cargo.lock`, and hardware CRC32C uses `std::arch` intrinsics with the existing slice-by-8 fallback (zero new crates required).
