---
type: Concept
title: "Pure-Rust Lakehouse Engine (vertebra-lake)"
description: "Companion crate crates/vertebra-lake and core-owned Python package python/vertebra/db/lake/ providing streaming Parquet I/O over vertebra-storage, Apache Iceberg REST and storage catalogs, DuckLake SQL catalogs with data inlining, and zero-data-copy Iceberg <-> DuckLake snapshot projection."
status: stable
tags:
  - domains
  - data
  - lakehouse
  - iceberg
  - ducklake
  - parquet
  - arrow
  - pyo3
generated:
  by: agent:flow-executor
  at: "2027-01-02T04:00:00Z"
verified:
  - by: agent:flow-executor
    at: "2027-01-02T04:00:00Z"
    commit: f7613b2a1
sources:
  - id: lake-cargo
    resource: repo:crates/vertebra-lake/Cargo.toml
    title: "vertebra-lake feature graph and SQL-driver-free default wheel manifest"
  - id: lake-parquet-io
    resource: repo:crates/vertebra-lake/src/parquet_io.rs::StorageAsyncFileReader
    title: "AsyncFileReader over ObjectStoreEngine, write-time ColumnStats, and row-group pruning"
  - id: lake-partition
    resource: repo:crates/vertebra-lake/src/partition.rs::iceberg_bucket_hash
    title: "Iceberg Appendix B Murmur3 x86_32 hash and partition transforms"
  - id: lake-iceberg-manifest
    resource: repo:crates/vertebra-lake/src/iceberg/manifest.rs::read_manifest
    title: "Pure-Rust Avro manifest-list and manifest codecs with Appendix D binary bounds"
  - id: lake-iceberg-rest
    resource: repo:crates/vertebra-lake/src/iceberg/rest.rs::IcebergRestCatalog
    title: "Iceberg REST catalog with OAuth2, Bearer, SigV4, /v1/config, and vended credentials"
  - id: lake-iceberg-storage
    resource: repo:crates/vertebra-lake/src/iceberg/storage_catalog.rs::IcebergStorageCatalog
    title: "Object-store Iceberg catalog using conditional PutMode::Create optimistic locking"
  - id: lake-ducklake-sql
    resource: repo:crates/vertebra-lake/src/ducklake/sql_backend.rs::DuckLakeSqlDialect
    title: "5-dialect DuckLake SQL renderer and opt-in pure-Rust SQL driver backends"
  - id: lake-ducklake-table
    resource: repo:crates/vertebra-lake/src/ducklake/table.rs::DuckLakeTable
    title: "DuckLake Parquet scans, delete files, data inlining, flush_inlined_data, and ACID commits"
  - id: lake-projection
    resource: repo:crates/vertebra-lake/src/ducklake/projection.rs::project_ducklake_to_iceberg
    title: "Zero-data-copy bidirectional Iceberg <-> DuckLake metadata snapshot projection"
  - id: lake-py-bindings
    resource: repo:crates/vertebra-lake/src/py.rs::_lake
    title: "Free-threaded gil_used=false PyO3 extension vertebra.db.lake._native"
  - id: lake-py-catalog
    resource: repo:python/vertebra/db/lake/catalog.py::SyncLakeCatalog
    title: "Core-owned Python SyncLakeCatalog, AsyncLakeCatalog, ArrowCursor, and SQL bridge"
---

# Pure-Rust Lakehouse Engine (`vertebra-lake`)

<!-- truth: start -->
- `crates/vertebra-lake/` compiles pure-Rust builds (`--no-default-features --features iceberg,ducklake`) with zero `libpython` or `PyInit__native` symbols, while default wheels (`default = ["pyo3", "iceberg", "ducklake"]`) remain SQL-driver-free and avoid bundling C++ `libduckdb`, `libpq`, or `libclntsh`.
- `StorageAsyncFileReader` implements `parquet::arrow::async_reader::AsyncFileReader` directly over `Arc<ObjectStoreEngine>` (`head` + coalesced `get_range`), feeding `ParquetScanStream` (`ArrowStreamSource`), Arrow C Stream Interface (`FFI_ArrowArrayStream`), and `VTBARROW` shared-memory delivery (`ThresholdArrowBatchWriter`).
- Apache Iceberg v1/v2 support covers REST catalogs (OAuth2, Bearer, AWS SigV4, `/v1/config` prefix negotiation, vended storage credentials, `409 Conflict` -> `LakeError::Conflict`) and object-store catalogs (`metadata/version-hint.text` + conditional `PutMode::Create`), pure-Rust Avro manifest codecs, two-level pruning, v2 position deletes, and time travel.
- DuckLake support implements all 10 standard `ducklake_*` catalog tables across 5 SQL dialects (`Sqlite`, `Postgres`, `DuckDb`, `Mysql`, `Oracle`), 5 opt-in pure-Rust SQL backends (`SqliteDuckLakeBackend`, `DuckDbDuckLakeBackend`, `PostgresDuckLakeBackend`, `MysqlDuckLakeBackend`, `OracleDuckLakeBackend` behind `catalog-{sqlite,duckdb,postgres,mysql,oracle}`), data inlining with transactional `flush_inlined_data()`, ACID snapshot commits, and Python sync/async SQL driver bridging (`SyncSQLiteDriver`, `AsyncDatabaseDriver`, or stdlib `sqlite3` fallback) isolated onto a dedicated `vtb-lake-sql` Python actor thread.
- Bidirectional `project_iceberg_to_ducklake` and `project_ducklake_to_iceberg` rewrite only catalog metadata while pointing at identical Parquet data and delete object keys (`bytes_copied == 0`), using atomic overwrite replacement on re-projection and failing closed with `LakeError::Unsupported` when un-flushed DuckLake inlined rows exist and `flush_inlined` is `false`.
- `vertebra.db.lake._native` declares `gil_used = false`, registers runtime thread label `vtb-lake`, freezes all public PyClasses with `immutable_type` (plus conditional `freelist = 128` on GIL builds), defers `AsyncLakeCatalog` DuckLake initialization lazily via `tokio::sync::OnceCell`, and detaches the GIL across every blocking I/O call.
<!-- truth: end -->

## Architecture & Module Boundaries

`vertebra-lake` layers format-neutral lakehouse traits on top of `vertebra-storage` (`default-features = false`) and `vertebra-db` (`arrow-ffi`, `arrow-shm`, `runtime`, `transport`)[^lake-cargo]:

- **Core Traits & Parquet Engine**: `catalog.rs` defines `LakeCatalog`, `LakeTable`, `TableIdentifier`, `TableSnapshot`, `PartitionSpec`, and `DataFileEntry`. `parquet_io.rs` provides `StorageAsyncFileReader`, `write_parquet_to_storage` (Zstd compression, `PARQUET:field_id` annotation, write-time `ColumnStats`), conservative `prune_data_files` / `prune_row_groups` (never pruning missing bounds or float columns with potential NaNs), and `ParquetScanStream`[^lake-parquet-io]. `partition.rs` implements Apache Iceberg Appendix B Murmur3 x86_32 hashing and partition transforms (`identity`, `bucket[N]`, `truncate[W]`, `year`, `month`, `day`, `hour`, `void`)[^lake-partition].
- **Apache Iceberg Backend (`feature = "iceberg"`)**: `iceberg/metadata.rs` models Iceberg v1/v2 `TableMetadata` JSON and bidirectional Arrow schema mapping; `iceberg/manifest.rs` encodes/decodes Avro OCF manifest lists and manifests by field name with Appendix D single-value binary bounds[^lake-iceberg-manifest]; `iceberg/rest.rs` implements bounded-response REST catalog operations with OAuth2/Bearer/SigV4 auth and vended credential merging[^lake-iceberg-rest]; `iceberg/storage_catalog.rs` performs optimistic commits via `PutConditionalOptions { if_not_exists: true, .. }`[^lake-iceberg-storage].
- **DuckLake Backend (`feature = "ducklake"`)**: `ducklake/sql_backend.rs` abstracts transactions and placeholder/DDL rendering across SQLite, PostgreSQL, DuckDB, MySQL, and Oracle[^lake-ducklake-sql]. `ducklake/table.rs` executes visibility-scoped scans (`begin_snapshot <= S AND (end_snapshot IS NULL OR end_snapshot > S)`), merges active Parquet data files (minus position-delete files) with active `ducklake_inlined_data_*` rows, rolls back and unlinks orphan Parquet files on snapshot primary-key conflicts, and exposes `flush_inlined_data()`[^lake-ducklake-table].
- **Metadata-Only Projection**: `ducklake/projection.rs` projects snapshots in either direction without copying Parquet data or delete bytes (`bytes_copied == 0`)[^lake-projection].
- **Python & PyO3 Surface**: `crates/vertebra-lake/src/py.rs` exports `vertebra.db.lake._native`[^lake-py-bindings], while `python/vertebra/db/lake/` remains owned by `vertebra-core` and lazily loads `_native` via `ensure_module("vertebra.db.lake._native", package="vertebra-core[lake]", extra="lake")`[^lake-py-catalog].

## Security & Concurrency Invariants

- **Secret Redaction**: `IcebergRestAuth`, `IcebergRestCatalogConfig`, `IcebergStorageCatalogConfig`, `IcebergCatalogConfig`, and `DuckLakeCatalogConfig` redact bearer tokens, OAuth2 secrets, SigV4 keys, storage options, headers, and metadata URLs in `Debug` / `__repr__`.
- **SQL Identifier & Path Safety**: DuckLake validates all schema, table, and column identifiers before DDL interpolation and binds all data values through `SqlParam`; Iceberg normalizes object URIs against table locations while rejecting path-traversal segments (`..`, `.`, NUL).
- **Fail-Closed Concurrency**: Conflicting commits return `LakeError::Conflict` (`SerializationFailure` in Python) without mutating cached metadata.

[^lake-cargo]: `crates/vertebra-lake/Cargo.toml` — Crate feature graph and SQL-driver-free default wheel manifest.
[^lake-parquet-io]: `crates/vertebra-lake/src/parquet_io.rs::StorageAsyncFileReader` — Coalescing `AsyncFileReader` over `ObjectStoreEngine`, `ColumnStats`, and row-group pruning.
[^lake-partition]: `crates/vertebra-lake/src/partition.rs::iceberg_bucket_hash` — Iceberg Appendix B Murmur3 x86_32 hash and partition transforms.
[^lake-iceberg-manifest]: `crates/vertebra-lake/src/iceberg/manifest.rs::read_manifest` — Pure-Rust Avro manifest-list and manifest codecs with Appendix D binary bounds.
[^lake-iceberg-rest]: `crates/vertebra-lake/src/iceberg/rest.rs::IcebergRestCatalog` — Iceberg REST catalog client with OAuth2, Bearer, SigV4, `/v1/config`, and vended credentials.
[^lake-iceberg-storage]: `crates/vertebra-lake/src/iceberg/storage_catalog.rs::IcebergStorageCatalog` — Object-store Iceberg catalog using conditional `PutMode::Create`.
[^lake-ducklake-sql]: `crates/vertebra-lake/src/ducklake/sql_backend.rs::DuckLakeSqlDialect` — 5-dialect DuckLake SQL renderer and opt-in pure-Rust SQL driver backends.
[^lake-ducklake-table]: `crates/vertebra-lake/src/ducklake/table.rs::DuckLakeTable` — DuckLake Parquet scans, delete files, data inlining, `flush_inlined_data`, and ACID commits.
[^lake-projection]: `crates/vertebra-lake/src/ducklake/projection.rs::project_ducklake_to_iceberg` — Zero-data-copy bidirectional Iceberg <-> DuckLake metadata snapshot projection.
[^lake-py-bindings]: `crates/vertebra-lake/src/py.rs::_lake` — Free-threaded `gil_used=false` PyO3 extension `vertebra.db.lake._native`.
[^lake-py-catalog]: `python/vertebra/db/lake/catalog.py::SyncLakeCatalog` — Core-owned Python `SyncLakeCatalog`, `AsyncLakeCatalog`, `ArrowCursor`, and SQL bridge.
