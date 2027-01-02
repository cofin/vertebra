---
type: Task
id: "ch13:t01"
chapter_id: ch13-lake-iceberg-and-ducklake
title: "Scaffold vertebra-lake core traits, Parquet I/O, pruning, and Murmur3 transforms"
description: "Pin workspace parquet and apache-avro crates and build the format-neutral vertebra-lake Rust core with streaming Parquet reads/writes over vertebra-storage, row-group pruning, column stats, and Murmur3 partition transforms."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - Cargo.toml
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/arrow_ffi.rs
  - crates/vertebra-db/src/arrow_shm.rs
  - crates/vertebra-db/src/connection.rs
  - crates/vertebra-storage/Cargo.toml
  - crates/vertebra-storage/src/store/mod.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-databricks/build.rs
files:
  - Cargo.toml
  - crates/vertebra-lake/Cargo.toml
  - crates/vertebra-lake/build.rs
  - crates/vertebra-lake/src/lib.rs
  - crates/vertebra-lake/src/error.rs
  - crates/vertebra-lake/src/catalog.rs
  - crates/vertebra-lake/src/scan.rs
  - crates/vertebra-lake/src/parquet_io.rs
  - crates/vertebra-lake/src/partition.rs
tests:
  - crates/vertebra-lake/src/parquet_io.rs
  - crates/vertebra-lake/src/partition.rs
  - crates/vertebra-lake/src/scan.rs
estimated_loc: 1150
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T05:00:00Z"
commit: "e18e45802"
last_verified_commit: "e18e45802"
last_verified_at: "2027-01-02T16:52:00Z"
verification_evidence: "cargo check --no-default-features --features iceberg,ducklake, cargo clippy -D warnings, 12/12 unit tests (Murmur3, Parquet stats/pruning, Kleene NULLs, ArrowStreamSource/C ABI/SHM), 2/2 XHigh APPROVE"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace Arrow dependency version pins and shared crates"
  - id: db-lib
    resource: repo:crates/vertebra-db/src/lib.rs
    title: "vertebra-db Arrow FFI, SHM, and transport exports"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ThresholdArrowBatchWriter
    title: "VTBARROW shared-memory Arrow IPC writer"
  - id: storage-engine
    resource: repo:crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "ObjectStoreEngine async head, range read, and multipart put methods"
  - id: storage-error
    resource: repo:crates/vertebra-storage/src/store/mod.rs::StorageError
    title: "Storage error variants for AlreadyExists and Precondition mapping"
tags:
  - lakehouse
  - parquet
  - arrow
  - rust
  - storage
---

# `ch13:t01` — Scaffold `vertebra-lake` Core Traits, Parquet I/O, Pruning & Murmur3

## Objective & Scope Boundary

Add workspace `parquet` (matching the workspace `arrow-*` version established in `ch01:t01`) and `apache-avro` dependencies to [`Cargo.toml`](../../../../../../../Cargo.toml)[^root-cargo], and scaffold `crates/vertebra-lake/` with its format-neutral lakehouse core, streaming Parquet reader/writer over `vertebra-storage`, statistics collection, row-group pruning, and Iceberg-compatible partition transforms.

In scope:
- Root `Cargo.toml` `[workspace.dependencies]` additions for `parquet` and `apache-avro`.
- `crates/vertebra-lake/` manifest (`default = ["pyo3", "iceberg", "ducklake"]`), `pyo3`-gated `build.rs`, `error.rs`, `catalog.rs`, `scan.rs`, `parquet_io.rs`, and `partition.rs`.
- Pure-Rust compilation with `--no-default-features --features iceberg,ducklake` linking `vertebra-storage` (`default-features = false`) and `vertebra-db` (`arrow-ffi`, `arrow-shm`, `runtime`, `transport`).

Out of scope:
- Iceberg REST/storage catalog implementations (`ch13:t02`), DuckLake SQL catalog (`ch13:t03`), and PyO3 bindings or wheel manifests (`ch13:t04`).

## Bounded Read Manifest

- `Cargo.toml` — Workspace `arrow-*`, `zstd`, `lz4_flex`, `flate2`, `reqwest`, `serde`, `tokio` pins.
- `crates/vertebra-db/Cargo.toml` and `crates/vertebra-db/src/lib.rs`[^db-lib] — Feature flags and `ArrowStreamSource` / `arrow_c_abi` / `arrow_shm` / `CancelHandle` exports.
- `crates/vertebra-db/src/arrow_ffi.rs`, `arrow_shm.rs`, `connection.rs` — Arrow stream, FFI, and SHM writer contracts.
- `crates/vertebra-storage/Cargo.toml`, `src/store/mod.rs`, `src/store/engine.rs` — `ObjectStoreEngine` range-read, multipart, and conditional put APIs plus `StorageError` mapping.
- `crates/vertebra-databricks/build.rs` — Companion crate `build.rs` template (adapted with `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX` guards from `ch01`).

## Symbol & Signature Contracts

Reference shared architecture in [`spec.md`](../spec.md):

- **Root `Cargo.toml`**:
  - `parquet = { version = "=<workspace-arrow-version>", default-features = false, features = ["arrow", "async", "flate2", "lz4", "snap", "zstd"] }`
  - `apache-avro = { version = "<latest-compatible>", default-features = false, features = ["snappy", "zstandard"] }` (pure Rust, zero C deps).
- **`crates/vertebra-lake/Cargo.toml`**:
  - `[lib] name = "_lake"`, `crate-type = ["cdylib", "rlib"]`.
  - Features: `default = ["pyo3", "iceberg", "ducklake"]` (keeps default wheels SQL-driver-free; Python local SQLite URIs route through `SyncSQLiteDriver`/`AsyncSQLiteDriver` or stdlib `sqlite3` bridge in `ch13:t04`), `iceberg = ["dep:apache-avro", "dep:reqwest"]`, `ducklake = []`, `pyo3 = ["dep:pyo3", "vertebra-core/pyo3", "vertebra-db/pyo3"]`, `extension-module = ["pyo3", "pyo3/extension-module"]`. Integration tests added in `ch13:t02` and `ch13:t03` declare `[[test]]` `required-features` (`["iceberg"]` for `iceberg_roundtrip`, `["ducklake", "catalog-sqlite"]` for `ducklake_roundtrip`) so default-feature `cargo test -p vertebra-lake` builds cleanly without SQL driver features.
  - `build.rs` mandates `std::env::var_os("CARGO_FEATURE_PYO3").is_some()` and `std::env::var_os("CARGO_CFG_UNIX").is_some()` guards around `pyo3_build_config` and `-Wl,-rpath` emission so `--no-default-features` links zero `libpython` symbols across native and cross-compiled targets.
- **`error.rs` (`LakeError`)**:
  - Variants: `NotFound(String)`, `Conflict(String)`, `InvalidSchema(String)`, `InvalidInput(String)`, `Unsupported(String)`, `Storage(#[from] vertebra_storage::store::StorageError)`, `Parquet(#[from] parquet::errors::ParquetError)`, `Arrow(String)`, `Catalog(String)`, `Cancelled`, plus `#[cfg(feature = "iceberg")] Avro(String)`.
- **`catalog.rs`**:
  - `TableIdentifier { pub namespace: Vec<String>, pub name: String }`, `TableSnapshot`, `PartitionTransform` (`Identity`, `Bucket(u32)`, `Truncate(u32)`, `Year`, `Month`, `Day`, `Hour`, `Void`), `PartitionField`, `PartitionSpec`, `DataFileEntry { pub path: String, pub file_size_bytes: u64, pub record_count: u64, pub partition_values: HashMap<String, Option<ScalarValue>>, pub column_stats: Vec<ColumnStats>, pub delete_files: Vec<String> }`.
  - `#[async_trait] pub trait LakeCatalog: Send + Sync` (`list_namespaces`, `create_namespace`, `list_tables`, `load_table`, `create_table`, `drop_table`).
  - `#[async_trait] pub trait LakeTable: Send + Sync` (`identifier`, `schema`, `current_snapshot`, `snapshots`, `snapshot_by_id`, `snapshot_at_timestamp_ms`, `plan_scan`, `scan`, `append_batches`).
- **`scan.rs`**:
  - `ScalarValue` (`Bool`, `Int32`, `Int64`, `Float32`, `Float64`, `Decimal128 { value: i128, precision: u8, scale: i8 }`, `String`, `Binary`, `Date32`, `Time64Micros`, `TimestampMicros`, `Uuid([u8; 16])`).
  - `ScanFilter` (`Eq`, `Ne`, `Lt`, `Le`, `Gt`, `Ge`, `In`, `IsNull`, `IsNotNull`, `And`, `Or`, `Not`).
  - `TableScanBuilder` with fluent `select_columns`, `filter`, `snapshot_id`, `as_of_timestamp_ms`, `batch_size`, `limit`, and terminals `to_arrow_stream() -> Result<Box<dyn ArrowStreamSource>, LakeError>`, `to_c_stream() -> Result<FFI_ArrowArrayStream, LakeError>`, and `to_shm_ipc(shm_name_hint: Option<&str>) -> Result<ArrowIpcDelivery, LakeError>` using `ThresholdArrowBatchWriter`[^db-arrow-shm].
- **`parquet_io.rs`**:
  - `StorageAsyncFileReader` implementing `parquet::arrow::async_reader::AsyncFileReader` directly over `Arc<ObjectStoreEngine>` (`head` + `get_range`)[^storage-engine], coalescing adjacent byte ranges so S3, GCS, Azure, OCI, local, and memory backends work uniformly.
  - `ColumnStats { pub field_id: i32, pub column_name: String, pub value_count: u64, pub null_count: u64, pub nan_count: Option<u64>, pub lower_bound: Option<ScalarValue>, pub upper_bound: Option<ScalarValue>, pub column_size_bytes: u64 }`.
  - `WrittenDataFile { pub path: String, pub file_size_bytes: u64, pub record_count: u64, pub column_stats: Vec<ColumnStats> }`.
  - `ParquetWriteOptions` (Zstd default, row-group target rows, optional `PARQUET:field_id` mapping) and `write_parquet_to_storage(store, path, schema, batches, opts) -> Result<WrittenDataFile, LakeError>`.
  - `prune_data_files(files, filter) -> Vec<&DataFileEntry>` and `prune_row_groups(metadata, schema, filter) -> Vec<usize>` evaluating min/max and null-count bounds conservatively.
  - `ParquetScanStream` implementing `vertebra_db::ArrowStreamSource` with bounded prefetch channel and `CancelHandle` cancellation propagation.
- **`partition.rs`**:
  - `murmur3_x86_32(bytes: &[u8], seed: u32) -> i32`, `iceberg_bucket_hash(value: &ScalarValue) -> Result<i32, LakeError>`, `bucket_partition(value: &ScalarValue, num_buckets: u32) -> Result<i32, LakeError>` computing `(hash & i32::MAX) % (num_buckets as i32)`.

## Edge Cases & Error Semantics

- **Conservative Pruning**: Unknown or incomparable statistics (`lower_bound: None` or NaN floats in `Float32`/`Float64`) must NEVER prune a file or row group; only provably disjoint bounds skip reading.
- **Empty Schema / Zero-Batch Writes**: Writing zero rows produces a valid zero-row Parquet file with schema metadata and `record_count = 0`, or returns `LakeError::InvalidInput` if schema is empty.
- **Row-Group Byte Skipping**: Counting `ObjectStoreEngine` range reads in tests must confirm pruned row groups incur zero column-chunk range fetches.
- **Storage Errors**: Map `StorageError::AlreadyExists` and `StorageError::Precondition`[^storage-error] cleanly when invoked from conditional writers; preserve `LakeError::Cancelled` when `CancelHandle` fires mid-scan.
- **Murmur3 Exactness**: `Decimal128` hashes minimal big-endian two's-complement bytes; `Int32` promotes to little-endian `i64`; `Time64`/`Timestamp` hash little-endian `i64`; `Uuid` hashes 16 big-endian bytes; `String` hashes raw UTF-8 bytes.

## Public-Seam Test Blueprint

- `partition.rs` unit tests: assert exact Apache Iceberg Appendix B Murmur3 reference hash outputs for `int(34)`, `long(34)`, `decimal(14.20)`, `date(2017-11-16)`, `time(22:31:08)`, `timestamp(2017-11-16T22:31:08)`, `string("iceberg")`, `uuid`, and `binary`, plus `truncate`, `year`/`month`/`day`/`hour`, and bucket bounds (`num_buckets == 0` -> `InvalidInput`).
- `parquet_io.rs` unit tests: write multi-row-group Parquet files into `ObjectStoreEngine::new(BackendConfig::Memory)` and `Local` tempdir; verify `ColumnStats` lower/upper/null counts; scan with column projection + `ScanFilter` and verify pruned row groups are skipped; verify `to_arrow_stream()`, `to_c_stream()` round-trip via `import_stream_ffi`, `to_shm_ipc()` `VTBARROW` decoding, and `CancelHandle` mid-stream cancellation.
- Pure-Rust linkage check: `cargo check -p vertebra-lake --no-default-features --features iceberg,ducklake` compiles cleanly without `pyo3`.

## Verification

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-lake --no-default-features --features iceberg,ducklake --all-targets -- -D warnings && cargo test -p vertebra-lake --no-default-features --features iceberg,ducklake
```

## Acceptance Criteria

1. `Cargo.toml` pins `parquet` to the active workspace Arrow version and adds pure-Rust `apache-avro`.
2. `crates/vertebra-lake` compiles and passes all unit tests with `--no-default-features --features iceberg,ducklake` (zero `pyo3` or `libpython` dependency).
3. `StorageAsyncFileReader` and `ParquetDataFileWriter` round-trip multi-row-group Parquet files over `ObjectStoreEngine` with verified column projection, min/max row-group pruning, `ColumnStats`, `ArrowStreamSource`, `FFI_ArrowArrayStream`, and `VTBARROW` SHM delivery.
4. Murmur3 bucket transform unit tests pass every Apache Iceberg Appendix B test vector.

## Notes & Discoveries

- `ObjectStoreEngine::inner` is `pub(super)`, while `ObjectStoreEngine::{head, get_range, put_opts, put_multipart}` are `pub async fn`. Wrapping `Arc<ObjectStoreEngine>` directly inside `StorageAsyncFileReader` preserves custom `OciObjectStore`, GCS KMS, and `TlsProfile` handling across every cloud backend without widening `inner` visibility.

[^root-cargo]: `Cargo.toml` — Workspace Arrow dependency version pins and shared crates.
[^db-lib]: `crates/vertebra-db/src/lib.rs` — `vertebra-db` Arrow FFI, SHM, and transport exports.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::ThresholdArrowBatchWriter` — `VTBARROW` shared-memory Arrow IPC writer.
[^storage-engine]: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` — `ObjectStoreEngine` async head, range read, and multipart put methods.
[^storage-error]: `crates/vertebra-storage/src/store/mod.rs::StorageError` — Storage error variants for `AlreadyExists` and `Precondition` mapping.
