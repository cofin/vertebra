# Planner Notes — `ch13-lake-iceberg-and-ducklake`

## Files Written

- `chapters/ch13-lake-iceberg-and-ducklake/spec.md`
- `chapters/ch13-lake-iceberg-and-ducklake/tasks/t01-lakehouse-core-and-parquet-engine.md`
- `chapters/ch13-lake-iceberg-and-ducklake/tasks/t02-apache-iceberg-backend.md`
- `chapters/ch13-lake-iceberg-and-ducklake/tasks/t03-ducklake-backend-and-projection.md`
- `chapters/ch13-lake-iceberg-and-ducklake/tasks/t04-pyo3-bindings-packaging-and-docs.md`
- `chapters/ch13-lake-iceberg-and-ducklake/planner-notes.md`

## Task Summaries

- `ch13:t01`: Pins workspace `parquet` (matched to upgraded `ch01:t01` Arrow version) and pure-Rust `apache-avro`, scaffolds SQL-driver-free `crates/vertebra-lake/` (`default = ["pyo3", "iceberg", "ducklake"]`, `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX` `build.rs` guards), and builds format-neutral catalog/table/scan traits plus streaming Parquet I/O, column stats, row-group pruning, and Murmur3 bucket transforms over `vertebra-storage`.
- `ch13:t02`: Implements the `iceberg` backend with REST Catalog (OAuth2, Bearer, SigV4, vended credentials, `/v1/config`) and object-store catalog (`PutMode::Create`), Avro manifest lists and manifests, metrics/partition pruning, position deletes, time travel, atomic append commits, and `[[test]] name = "iceberg_roundtrip" required-features = ["iceberg"]`.
- `ch13:t03`: Implements the `ducklake` backend with standard `ducklake_*` SQL catalog schema across 5 SQL dialects (SQLite, PostgreSQL, DuckDB, MySQL, Oracle), Parquet data/delete scans, data inlining and transactional flush, ACID SQL snapshot commits, DuckDB 2.0 on-disk interoperability tests (`[[test]] name = "ducklake_roundtrip" required-features = ["ducklake", "catalog-sqlite"]`), and zero-data-copy Iceberg <-> DuckLake snapshot projection.
- `ch13:t04`: Adds free-threaded `vertebra.db.lake._native` PyO3 bindings (`gil_used = false`, `vtb-lake`), core-owned `python/vertebra/db/lake/` with `ArrowCursor`/`__arrow_c_stream__` and Python SQLite (`SyncSQLiteDriver`/`AsyncSQLiteDriver` + stdlib `sqlite3`) / Vertebra SQL driver bridge, full companion wheel manifest wiring (`depends_on: ["ch12:t04", ...]`, `wire-platform` `p3`, `expected_count` `16->17` / `20->21`, `ENGINE_RS_ARGS_lake`, sibling companion excludes, `crates/vertebra-core/src/runtime.rs`), GIL/wheel tests, OKF `lakehouse.md` (+ `domains/index.md`, `knowledge/index.md`, `bundles/index.md`, `AGENTS.md`, `review-pyo3-bridge/SKILL.md`), and `docs/usage/lakehouse.md` (+ `docs/usage/index.md`, `zensical.toml`).

## Root Spec Issues

- None. Note: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` keeps `inner: Arc<dyn ObjectStore>` as `pub(super)`, so `ch13:t01` implements `parquet::arrow::async_reader::AsyncFileReader` directly over `ObjectStoreEngine::{head, get_range}` to preserve custom OCI, GCS KMS, and `TlsProfile` connectors without widening `inner`.

## Open Questions

- Confirm during `ch13:t03` execution whether CI runners have the DuckDB 2.0 `ducklake` extension pre-cached locally; if absent in offline CI, keep schema/Parquet interoperability assertions unconditional and gate live `ATTACH 'ducklake:...'` on local extension availability (without performing silent network downloads inside sandboxed tests).
