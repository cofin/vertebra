---
type: Task
id: "ch13:t03"
chapter_id: ch13-lake-iceberg-and-ducklake
title: "Implement DuckLake SQL catalog, data inlining, DuckDB 2.0 interop, and snapshot projection"
description: "Build the feature-gated DuckLake SQL catalog over Vertebra pure-Rust SQL drivers with Parquet data and delete scans, data inlining and flush, ACID snapshot commits, DuckDB 2.0 interoperability tests, and zero-copy Iceberg <-> DuckLake snapshot projection."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch13:t01"
  - "ch13:t02"
read_set:
  - Cargo.toml
  - crates/vertebra-sqlite/Cargo.toml
  - crates/vertebra-postgres/Cargo.toml
  - crates/vertebra-duckdb/Cargo.toml
  - crates/vertebra-mysql/Cargo.toml
  - crates/vertebra-oracle/Cargo.toml
  - crates/vertebra-storage/src/store/engine.rs
files:
  - crates/vertebra-lake/Cargo.toml
  - crates/vertebra-lake/src/lib.rs
  - crates/vertebra-lake/src/ducklake/mod.rs
  - crates/vertebra-lake/src/ducklake/sql_backend.rs
  - crates/vertebra-lake/src/ducklake/schema.rs
  - crates/vertebra-lake/src/ducklake/catalog.rs
  - crates/vertebra-lake/src/ducklake/table.rs
  - crates/vertebra-lake/src/ducklake/projection.rs
tests:
  - crates/vertebra-lake/tests/ducklake_roundtrip.rs
estimated_loc: 1550
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T05:00:00Z"
commit: "e18e45802"
last_verified_commit: "e18e45802"
last_verified_at: "2027-01-02T16:52:00Z"
verification_evidence: "6/6 ducklake_roundtrip tests (5-dialect DDL/placeholders, ACID inlining/flush, LargeUtf8/LargeBinary, bidirectional zero-copy projection, prefixed cloud confinement) + duckdb_catalog_backend_roundtrip + all 5 catalog-* checks, 2/2 XHigh APPROVE"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace member crates and shared async SQL driver versions"
  - id: sqlite-cargo
    resource: repo:crates/vertebra-sqlite/Cargo.toml
    title: "SQLite pure-Rust crate manifest for lightweight DuckLake catalog backend"
  - id: duckdb-cargo
    resource: repo:crates/vertebra-duckdb/Cargo.toml
    title: "DuckDB 2.0 crate pin for DuckLake on-disk interoperability tests"
  - id: postgres-cargo
    resource: repo:crates/vertebra-postgres/Cargo.toml
    title: "PostgreSQL pure-Rust crate manifest for optional catalog-postgres feature"
  - id: mysql-cargo
    resource: repo:crates/vertebra-mysql/Cargo.toml
    title: "MySQL pure-Rust crate manifest for optional catalog-mysql feature"
  - id: oracle-cargo
    resource: repo:crates/vertebra-oracle/Cargo.toml
    title: "Oracle pure-Rust crate manifest for optional catalog-oracle feature"
  - id: storage-engine
    resource: repo:crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "ObjectStoreEngine backing DuckLake Parquet data and delete files"
tags:
  - lakehouse
  - ducklake
  - iceberg
  - duckdb
  - sql-catalog
  - rust
---

# `ch13:t03` — DuckLake SQL Catalog, Data Inlining, DuckDB 2.0 Interop & Projection

## Objective & Scope Boundary

Implement the `#[cfg(feature = "ducklake")]` DuckLake lakehouse backend in `crates/vertebra-lake/src/ducklake/` over Vertebra's pure-Rust SQL drivers (SQLite, PostgreSQL, DuckDB, MySQL, Oracle) and `vertebra-storage`, plus bidirectional metadata-only Iceberg <-> DuckLake snapshot projection (`#[cfg(all(feature = "iceberg", feature = "ducklake"))]`) with zero data-file copying.

In scope:
- Standard DuckLake SQL catalog schema (`ducklake_metadata`, `ducklake_snapshot`, `ducklake_snapshot_changes`, `ducklake_schema`, `ducklake_table`, `ducklake_column`, `ducklake_data_file`, `ducklake_delete_file`, `ducklake_file_column_stats`, `ducklake_inlined_data_tables`, `ducklake_inlined_data_*`).
- `DuckLakeSqlBackend` async trait with `DuckLakeSqlDialect` (`Sqlite`, `Postgres`, `DuckDb`, `Mysql`, `Oracle`) rendering dialect-correct DDL and positional placeholders (`?`, `$1`, `:1`), plus opt-in pure-Rust driver feature integrations (`catalog-sqlite`, `catalog-postgres`, `catalog-duckdb`, `catalog-mysql`, `catalog-oracle`, all linked with `default-features = false`).
- Parquet data-file and delete-file scans on `vertebra-storage`, data inlining (`data_inlining_row_limit`) and atomic `flush_inlined_data()`, ACID SQL snapshot commits, and time travel.
- DuckDB 2.0 `ducklake` on-disk interoperability tests (using `vertebra-duckdb` in `[dev-dependencies]` with `default-features = false` so default wheels never bundle C++ `libduckdb`).
- Metadata-only `project_iceberg_to_ducklake` and `project_ducklake_to_iceberg` snapshot projection.

Out of scope:
- PyO3 bindings, Python driver callback adapters, and wheel manifests (`ch13:t04`).

## Bounded Read Manifest

- `Cargo.toml`[^root-cargo] — Workspace crate layout and lint rules.
- `crates/vertebra-sqlite/Cargo.toml`, `vertebra-postgres/Cargo.toml`, `vertebra-duckdb/Cargo.toml`, `vertebra-mysql/Cargo.toml`, `vertebra-oracle/Cargo.toml` — Pure-Rust driver feature names (`default-features = false` after `ch01`).
- `crates/vertebra-storage/src/store/engine.rs` — `ObjectStoreEngine` backing Parquet data and delete files.
- `crates/vertebra-lake/src/{catalog.rs,error.rs,parquet_io.rs,scan.rs}` (`ch13:t01`) and `crates/vertebra-lake/src/iceberg/{metadata.rs,manifest.rs,table.rs}` (`ch13:t02`).

## Symbol & Signature Contracts

Reference shared traits from [`spec.md`](../spec.md):

- **`crates/vertebra-lake/Cargo.toml`**:
  - Keep `default = ["pyo3", "iceberg", "ducklake"]` SQL-driver-free (`catalog-sqlite`, `catalog-postgres`, `catalog-duckdb`, `catalog-mysql`, `catalog-oracle` remain opt-in features).
  - Declare `[[test]]` `name = "ducklake_roundtrip"` with `required-features = ["ducklake", "catalog-sqlite"]` so default-feature `cargo test -p vertebra-lake` compiles cleanly without bundling SQL driver crates, while `cargo test -p vertebra-lake --features catalog-sqlite` (and `ENGINE_RS_ARGS_lake`) executes the full DuckLake integration suite.
- **`ducklake/sql_backend.rs`**:
  - `pub enum DuckLakeSqlDialect { Sqlite, Postgres, DuckDb, Mysql, Oracle }` with `placeholder(index: usize) -> String` (`?`, `$N`, `:N`), `quote_ident(name: &str) -> String`, and dialect DDL type mapping (`BIGINT`/`NUMBER(19)`, `VARCHAR`/`TEXT`/`CLOB`, `TIMESTAMP`).
  - `pub enum SqlParam { Null, Bool(bool), Int64(i64), Float64(f64), Text(String), Bytes(Vec<u8>) }` and `pub struct SqlRow { pub columns: Vec<String>, pub values: Vec<SqlParam> }`.
  - `#[async_trait] pub trait DuckLakeSqlTransaction: Send`: `query(&mut self, sql: &str, params: &[SqlParam]) -> Result<Vec<SqlRow>, LakeError>`, `execute(&mut self, sql: &str, params: &[SqlParam]) -> Result<u64, LakeError>`, `commit(self: Box<Self>) -> Result<(), LakeError>`, `rollback(self: Box<Self>) -> Result<(), LakeError>`.
  - `#[async_trait] pub trait DuckLakeSqlBackend: Send + Sync`: `dialect(&self) -> DuckLakeSqlDialect`, `begin(&self) -> Result<Box<dyn DuckLakeSqlTransaction>, LakeError>`.
  - Feature-gated native driver adapters (`catalog-sqlite`[^sqlite-cargo], `catalog-postgres`[^postgres-cargo], `catalog-duckdb`[^duckdb-cargo], `catalog-mysql`[^mysql-cargo], `catalog-oracle`[^oracle-cargo]) wrapping each Vertebra pure-Rust driver handle without `pyo3`.
- **`ducklake/schema.rs`**:
  - `init_catalog_ddl(dialect: DuckLakeSqlDialect) -> Vec<String>` creating `ducklake_metadata` (version `0.2`/`0.3`, `data_path`), `ducklake_snapshot`, `ducklake_snapshot_changes`, `ducklake_schema`, `ducklake_table`, `ducklake_column`, `ducklake_data_file`, `ducklake_delete_file`, `ducklake_file_column_stats`, and `ducklake_inlined_data_tables`.
  - `ducklake_inlined_table_name(table_id: i64, schema_version: i64) -> String` (`ducklake_inlined_data_<table_id>_<schema_version>` with columns `row_id`, `begin_snapshot`, `end_snapshot`, plus user columns).
  - Bidirectional DuckLake SQL type strings (`boolean`, `int32`, `int64`, `float32`, `float64`, `decimal(p,s)`, `varchar`, `blob`, `date`, `time`, `timestamp`, `timestamptz`, `uuid`) <-> Arrow `DataType`.
- **`ducklake/catalog.rs` & `ducklake/table.rs`**:
  - `DuckLakeCatalogConfig { data_path: String, data_inlining_row_limit: u64 }` and `DuckLakeCatalog` implementing `LakeCatalog`.
  - `DuckLakeTable` implementing `LakeTable` plus `pub async fn flush_inlined_data(&self) -> Result<Option<TableSnapshot>, LakeError>`.
  - Visibility predicate: `begin_snapshot <= <snap> AND (end_snapshot IS NULL OR end_snapshot > <snap>)`.
  - Scan merges active Parquet `ducklake_data_file` rows (pruned via `ducklake_file_column_stats` and filtered against active `ducklake_delete_file` position deletes) with active rows from `ducklake_inlined_data_*` into one `ArrowStreamSource`.
  - Append path: if `row_count <= data_inlining_row_limit`, inserts directly into `ducklake_inlined_data_<table_id>_<schema_version>` inside the snapshot SQL transaction; otherwise writes Parquet to `ObjectStoreEngine`[^storage-engine] first, then commits `ducklake_snapshot`, `ducklake_data_file`, and `ducklake_file_column_stats` in one ACID transaction.
- **`ducklake/projection.rs` (`#[cfg(all(feature = "iceberg", feature = "ducklake"))]`)**:
  - `pub struct ProjectionResult { pub target_snapshot: TableSnapshot, pub referenced_data_files: usize, pub referenced_delete_files: usize, pub bytes_copied: u64 }` (invariant: `bytes_copied == 0`).
  - `pub async fn project_iceberg_to_ducklake(iceberg_table: &IcebergTable, ducklake_catalog: &DuckLakeCatalog, target: &TableIdentifier, snapshot_id: Option<i64>) -> Result<ProjectionResult, LakeError>`.
  - `pub async fn project_ducklake_to_iceberg(ducklake_table: &DuckLakeTable, iceberg_catalog: &dyn LakeCatalog, target: &TableIdentifier, snapshot_id: Option<i64>, flush_inlined: bool) -> Result<ProjectionResult, LakeError>`.

## Edge Cases & Error Semantics

- **ACID Snapshot Conflict**: If two concurrent writers compute the same `next_snapshot_id`, the SQL primary-key violation on `ducklake_snapshot(snapshot_id)` rolls back the transaction and returns `LakeError::Conflict`; any uncommitted orphan Parquet file written before commit is unlinked on best-effort rollback cleanup.
- **Un-flushed Inlined Rows on Projection**: `project_ducklake_to_iceberg` checks for live `ducklake_inlined_data_*` rows in the target snapshot; when present and `flush_inlined == false`, it returns `LakeError::Unsupported("flush inlined DuckLake rows before projecting to Iceberg or pass flush_inlined=true")`.
- **SQL Identifier Safety**: Validate namespace, table, and column identifiers strictly before DDL execution; never interpolate untrusted strings into SQL literals (bind all values via `SqlParam`).
- **Delete File Scoping**: Position deletes in `ducklake_delete_file` apply only to their matching `data_file_id` and snapshot visibility range (`begin_snapshot <= snap AND (end_snapshot IS NULL OR end_snapshot > snap)`).
- **Offline DuckDB Extension Handling**: In DuckDB 2.0 interop tests, verify the SQLite metadata tables and Parquet files match DuckDB 2.0 `ducklake` catalog layout unconditionally; execute live `ATTACH 'ducklake:...'` round-trip when the DuckDB `ducklake` extension is present locally (never attempting silent network downloads inside sandboxed tests).

## Public-Seam Test Blueprint

In `crates/vertebra-lake/tests/ducklake_roundtrip.rs`:
- **ACID Lifecycle & Inlining**: Create DuckLake catalog on SQLite + `Local`/`Memory` `ObjectStoreEngine`; verify small appends (`<= data_inlining_row_limit`) write zero Parquet objects and scan cleanly; call `flush_inlined_data()` and assert one Parquet file + `ducklake_file_column_stats` are committed and inlined rows have `end_snapshot` set; append a large batch directly to Parquet; verify time travel across all 3 snapshots and verify concurrent snapshot-ID conflict rolls back with `LakeError::Conflict`.
- **Delete Files & Pruning**: Register a position-delete file for a data file and assert deleted rows disappear at the new snapshot while remaining visible when time-traveling to the prior snapshot; assert `ducklake_file_column_stats` prunes non-matching files before opening Parquet.
- **5-Dialect SQL Matrix**: Assert `init_catalog_ddl` and parameterized query builders emit valid placeholders (`?`, `$1`, `:1`) and DDL syntax for `Sqlite`, `Postgres`, `DuckDb`, `Mysql`, and `Oracle`.
- **DuckDB 2.0 Interoperability**: Open the SQLite catalog + Parquet data directory with `vertebra-duckdb` (`default-features = false` dev-dep), validate all `ducklake_*` catalog table schemas/rows via SQL queries and `read_parquet(...)`, and run live `ATTACH 'ducklake:sqlite:...'` verification when the DuckDB `ducklake` extension is installed.
- **Bidirectional Zero-Copy Snapshot Projection**: Project an Iceberg table (2 snapshots + position delete) into DuckLake and back into a new Iceberg table; wrap `ObjectStoreEngine` with a PUT-counting spy to prove zero Parquet data-file PUTs occur (`bytes_copied == 0`) and assert projected Arrow scan results are row-for-row identical.

## Verification

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-lake --no-default-features --features iceberg,ducklake,catalog-sqlite --all-targets -- -D warnings && cargo test -p vertebra-lake --no-default-features --features iceberg,ducklake,catalog-sqlite
```

## Acceptance Criteria

1. DuckLake catalog creates and queries all standard `ducklake_*` metadata tables across all 5 SQL dialect renderers (`Sqlite`, `Postgres`, `DuckDb`, `Mysql`, `Oracle`).
2. Data inlining, `flush_inlined_data()`, Parquet data/delete scans, ACID snapshot commits, time travel, and conflict rollback pass integration tests on SQLite + `ObjectStoreEngine`.
3. On-disk DuckDB 2.0 interoperability test passes cleanly without bundling C++ `libduckdb` into default `vertebra-lake` features.
4. Iceberg <-> DuckLake bidirectional projection passes with `bytes_copied == 0` and identical Arrow output, failing closed on un-flushed inlined rows when `flush_inlined == false`.

## Notes & Discoveries

- Keeping `catalog-sqlite`, `catalog-duckdb`, `catalog-postgres`, `catalog-mysql`, and `catalog-oracle` as opt-in Cargo features keeps the default `vertebra-lake` companion wheel completely SQL-driver-free and free of bundled C++ `libduckdb`, while `ch13:t04` routes Python local SQLite URIs through `SyncSQLiteDriver`/`AsyncSQLiteDriver` (or stdlib `sqlite3` bridge) and accepts any installed Vertebra SQL driver directly.

[^root-cargo]: `Cargo.toml` — Workspace member crates and shared async SQL driver versions.
[^sqlite-cargo]: `crates/vertebra-sqlite/Cargo.toml` — SQLite pure-Rust crate manifest for lightweight DuckLake catalog backend.
[^duckdb-cargo]: `crates/vertebra-duckdb/Cargo.toml` — DuckDB 2.0 crate pin for DuckLake on-disk interoperability tests.
[^postgres-cargo]: `crates/vertebra-postgres/Cargo.toml` — PostgreSQL pure-Rust crate manifest for optional `catalog-postgres` feature.
[^mysql-cargo]: `crates/vertebra-mysql/Cargo.toml` — MySQL pure-Rust crate manifest for optional `catalog-mysql` feature.
[^oracle-cargo]: `crates/vertebra-oracle/Cargo.toml` — Oracle pure-Rust crate manifest for optional `catalog-oracle` feature.
[^storage-engine]: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` — `ObjectStoreEngine` backing DuckLake Parquet data and delete files.
