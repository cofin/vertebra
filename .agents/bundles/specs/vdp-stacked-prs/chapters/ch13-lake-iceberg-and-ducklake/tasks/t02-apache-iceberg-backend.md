---
type: Task
id: "ch13:t02"
chapter_id: ch13-lake-iceberg-and-ducklake
title: "Implement Apache Iceberg REST and storage catalogs, manifests, and atomic commits"
description: "Build the feature-gated Apache Iceberg v2 backend in vertebra-lake with REST and object-store catalogs, Avro manifest lists and manifests, partition and metrics pruning, position deletes, time travel, and atomic Parquet append commits."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch13:t01"
read_set:
  - Cargo.toml
  - crates/vertebra-storage/src/signing.rs
  - crates/vertebra-storage/src/store/mod.rs
  - crates/vertebra-storage/src/store/engine.rs
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-lake/Cargo.toml
files:
  - crates/vertebra-lake/Cargo.toml
  - crates/vertebra-lake/src/lib.rs
  - crates/vertebra-lake/src/iceberg/mod.rs
  - crates/vertebra-lake/src/iceberg/metadata.rs
  - crates/vertebra-lake/src/iceberg/manifest.rs
  - crates/vertebra-lake/src/iceberg/pruning.rs
  - crates/vertebra-lake/src/iceberg/rest.rs
  - crates/vertebra-lake/src/iceberg/storage_catalog.rs
  - crates/vertebra-lake/src/iceberg/table.rs
tests:
  - crates/vertebra-lake/tests/iceberg_roundtrip.rs
estimated_loc: 1450
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T05:00:00Z"
commit: "e18e45802"
last_verified_commit: "e18e45802"
last_verified_at: "2027-01-02T16:52:00Z"
verification_evidence: "6/6 iceberg_roundtrip integration tests (REST OAuth2/SigV4/409, storage catalog, Avro manifests, position deletes, concurrent two-writer ACID, path confinement), 2/2 XHigh APPROVE"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace reqwest, serde_json, rustls, and arrow dependency pins"
  - id: storage-signing
    resource: repo:crates/vertebra-storage/src/signing.rs::AwsSigV4HeaderConfig
    title: "AWS SigV4 request header signer for Iceberg REST endpoints"
  - id: storage-engine
    resource: repo:crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Conditional put_opts PutMode::Create and byte range access"
  - id: storage-error
    resource: repo:crates/vertebra-storage/src/store/mod.rs::StorageError
    title: "StorageError::AlreadyExists mapping for optimistic metadata commits"
tags:
  - lakehouse
  - iceberg
  - avro
  - rest-catalog
  - rust
---

# `ch13:t02` — Apache Iceberg REST & Storage Catalogs, Manifests & Atomic Commits

## Objective & Scope Boundary

Implement the `#[cfg(feature = "iceberg")]` Apache Iceberg v2 engine in `crates/vertebra-lake/src/iceberg/` supporting Iceberg REST Catalogs (Polaris, Unity Catalog UniForm, BigLake Iceberg, Tabular) and object-store/Hadoop catalogs, Avro manifest-list and manifest reading/writing, two-level pruning, time travel, and atomic Parquet append commits.

In scope:
- Iceberg v1/v2 `TableMetadata` JSON model and Arrow <-> Iceberg schema field-ID mapping.
- Pure-Rust Avro OCF manifest-list (`snap-*.avro`) and manifest (`*-m*.avro`) reader/writer including single-value binary stat encoding per Iceberg spec Appendix D.
- Manifest-list partition-summary pruning, manifest file-metrics pruning, and v2 position-delete filtering (`file_path`, `pos`).
- Iceberg REST Catalog client (OAuth2 `/v1/oauth/tokens`, Bearer token, AWS SigV4 via `AwsSigV4HeaderConfig`[^storage-signing], `/v1/config` prefix resolution, vended storage credentials, `assert-ref-snapshot-id` commit).
- Object-store/Hadoop catalog (`metadata/version-hint.text` + `v<N>.metadata.json`) using `PutConditionalOptions { if_not_exists: true, .. }` (`PutMode::Create`)[^storage-engine].
- `IcebergTable` implementing `LakeTable` (`ch13:t01`) with time travel and atomic append.

Out of scope:
- DuckLake SQL catalog and Iceberg <-> DuckLake projection (`ch13:t03`).
- PyO3 bindings and Python wrappers (`ch13:t04`).

## Bounded Read Manifest

- `Cargo.toml`[^root-cargo] — Shared `reqwest`, `serde`, `serde_json`, `uuid`, `chrono`, and `apache-avro` workspace pins.
- `crates/vertebra-storage/src/signing.rs` — `AwsSigV4HeaderConfig` for SigV4 REST catalog authentication.
- `crates/vertebra-storage/src/store/mod.rs` and `crates/vertebra-storage/src/store/engine.rs` — `ObjectStoreEngine::put_opts`, `PutConditionalOptions`, and `StorageError::AlreadyExists`.
- `crates/vertebra-lake/src/{catalog.rs,error.rs,parquet_io.rs,partition.rs,scan.rs}` (created in `ch13:t01`) — Core traits, `ParquetDataFileWriter`, `StorageAsyncFileReader`, and `ScanFilter`.

## Symbol & Signature Contracts

Reference core traits (`LakeCatalog`, `LakeTable`, `TableSnapshot`, `TableScanBuilder`, `ColumnStats`) from [`spec.md`](../spec.md):

- **`crates/vertebra-lake/Cargo.toml`**:
  - Declare `[[test]]` `name = "iceberg_roundtrip"` with `required-features = ["iceberg"]` so `cargo test -p vertebra-lake` compiles the integration suite only when `iceberg` is enabled.
- **`iceberg/metadata.rs`**:
  - `IcebergTableMetadata` (`format_version: i32`, `table_uuid: String`, `location: String`, `last_sequence_number: i64`, `last_updated_ms: i64`, `last_column_id: i32`, `schemas: Vec<IcebergSchema>`, `current_schema_id: i32`, `partition_specs: Vec<IcebergPartitionSpec>`, `default_spec_id: i32`, `properties: HashMap<String, String>`, `current_snapshot_id: Option<i64>`, `snapshots: Vec<IcebergSnapshot>`, `snapshot_log: Vec<SnapshotLogEntry>`, `metadata_log: Vec<MetadataLogEntry>`).
  - `arrow_schema_to_iceberg(schema: &SchemaRef, start_field_id: i32) -> Result<IcebergSchema, LakeError>` and `iceberg_schema_to_arrow(schema: &IcebergSchema) -> Result<SchemaRef, LakeError>`.
- **`iceberg/manifest.rs`**:
  - `ManifestListEntry`, `ManifestEntry`, `ManifestStatus` (`Existing = 0`, `Added = 1`, `Deleted = 2`), `DataFileContent` (`Data = 0`, `PositionDeletes = 1`, `EqualityDeletes = 2`), `IcebergDataFile`.
  - `read_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestListEntry>, LakeError>` and `write_manifest_list(entries: &[ManifestListEntry], format_version: i32) -> Result<Vec<u8>, LakeError>`.
  - `read_manifest(bytes: &[u8]) -> Result<Vec<ManifestEntry>, LakeError>` and `write_manifest(schema: &IcebergSchema, spec: &IcebergPartitionSpec, entries: &[ManifestEntry], format_version: i32) -> Result<Vec<u8>, LakeError>`.
  - `encode_iceberg_single_value(&ScalarValue) -> Vec<u8>` and `decode_iceberg_single_value(bytes: &[u8], data_type: &DataType) -> Result<ScalarValue, LakeError>`.
- **`iceberg/pruning.rs`**:
  - `prune_manifest_list(entries, spec, schema, filter)` and `prune_manifest_entries(entries, schema, filter)`.
  - `apply_position_deletes(batch: RecordBatch, file_path: &str, row_offset: u64, delete_positions: &RoaringOrSortedSet) -> Result<RecordBatch, LakeError>`.
- **`iceberg/rest.rs`**:
  - `IcebergRestAuth` (`None`, `Bearer(String)`, `OAuth2ClientCredentials { client_id, client_secret, scope, token_url }`, `SigV4(AwsSigV4HeaderConfig)`).
  - `IcebergRestCatalogConfig { uri, warehouse, prefix, auth, storage_options, headers, timeout_secs }` and `IcebergRestCatalog` implementing `LakeCatalog`.
  - Supports `/v1/config`, namespace CRUD, table load/create/drop, vended credentials (`config` map merging into `ObjectStoreEngine`), and `commit_table` with `requirements: [AssertRefSnapshotId]` and `updates: [AddSnapshot, SetSnapshotRef]`.
- **`iceberg/storage_catalog.rs`**:
  - `IcebergStorageCatalogConfig { warehouse_uri, storage_options }` and `IcebergStorageCatalog` implementing `LakeCatalog`.
  - Resolves current version from `metadata/version-hint.text` (or highest `v<N>.metadata.json` when absent), writes `v<N+1>.metadata.json` with `PutConditionalOptions { if_not_exists: true, .. }`, maps `StorageError::AlreadyExists`[^storage-error] to `LakeError::Conflict`, and updates `version-hint.text`.
- **`iceberg/table.rs`**:
  - `IcebergTable` implementing `LakeTable`: resolves active or time-travel snapshot (`snapshot_id` or latest `timestamp_ms <= as_of_timestamp_ms`), plans pruned data/delete files, streams Parquet batches with delete filtering, and commits atomic appends.

## Edge Cases & Error Semantics

- **Optimistic Commit Conflicts**: REST HTTP `409 Conflict` and storage `StorageError::AlreadyExists` must return `LakeError::Conflict` without modifying caller-visible cached metadata; callers can reload and retry cleanly.
- **Time-Travel Boundaries**: Requesting an unknown `snapshot_id` or `as_of_timestamp_ms` earlier than the oldest snapshot returns `LakeError::NotFound`. Specifying both `snapshot_id` and `as_of_timestamp_ms` returns `LakeError::InvalidInput`.
- **Iceberg v1 vs v2 Manifests**: Handle missing v2 `sequence_number` / `min_sequence_number` fields cleanly on v1 manifests (`0` default) and fail explicitly with `LakeError::Unsupported` on unsupported `format-version > 2` or equality deletes not yet applied.
- **Relative & Absolute Data File URIs**: Normalize `s3://`, `gs://`, `abfs://`, `file://`, and warehouse-relative paths against the table `ObjectStoreEngine` root without escaping the configured prefix.
- **Vended Credentials Refresh**: When REST `/tables/{name}` returns `config` keys (`s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, `gcs.oauth2.token`, `adls.sas-token`), build a scoped `ObjectStoreEngine` using those keys without leaking credentials in error strings or debug logs.

## Public-Seam Test Blueprint

In `crates/vertebra-lake/tests/iceberg_roundtrip.rs`:
- **Storage Catalog Round-Trip**: Create partitioned table on `Memory` and `Local` `ObjectStoreEngine`, append batch 1 (snapshot S1) and batch 2 (snapshot S2), scan current snapshot, time-travel to S1 via `snapshot_id` and via `as_of_timestamp_ms`, verify column projection and predicate pruning skip pruned Parquet files, and verify concurrent commit from stale metadata returns `LakeError::Conflict`.
- **REST Catalog Mock Server**: Spin up an in-process loopback `hyper` HTTP server implementing `/v1/config`, `/v1/oauth/tokens`, namespace CRUD, table load/create/commit (with vended `config` and `409 Conflict` enforcement on stale `assert-ref-snapshot-id`); verify OAuth2 token exchange, SigV4 header presence, create/append/scan/time-travel, and conflict handling.
- **Avro Manifest & Position Delete Fidelity**: Round-trip Iceberg v2 manifest lists and manifests with binary `lower_bounds`/`upper_bounds` across int, long, decimal, date, timestamp, string, and UUID columns; write a position-delete Parquet file (`file_path`, `pos`) referenced by a delete manifest (`content = 1`) and assert deleted row indices are excluded from `to_arrow_stream()`.

## Verification

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-lake --no-default-features --features iceberg --all-targets -- -D warnings && cargo test -p vertebra-lake --no-default-features --features iceberg
```

## Acceptance Criteria

1. `IcebergStorageCatalog` and `IcebergRestCatalog` pass full create, append, scan, projection, pruning, time-travel, position-delete, and concurrent-conflict integration tests under `--no-default-features --features iceberg`.
2. Avro manifest lists and manifests conform to Iceberg v2 field names and single-value binary bound encodings.
3. REST catalog handles `/v1/config` prefixes, OAuth2/Bearer/SigV4 auth, and vended credentials without leaking secrets.
4. Concurrent conflicting commits fail closed with `LakeError::Conflict` on both REST (`409`) and object-store (`PutMode::Create` -> `AlreadyExists`) backends.

## Notes & Discoveries

- Verify `apache-avro` schema-compatibility options when reading manifests written by external engines (Spark, DuckDB, Trino) where optional manifest fields (`key_metadata`, `split_offsets`, `sort_order_id`) may be omitted or ordered differently; decode by field name rather than positional tuple index.

[^root-cargo]: `Cargo.toml` — Workspace `reqwest`, `serde_json`, `rustls`, and `arrow` dependency pins.
[^storage-signing]: `crates/vertebra-storage/src/signing.rs::AwsSigV4HeaderConfig` — AWS SigV4 request header signer for Iceberg REST endpoints.
[^storage-engine]: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` — Conditional `put_opts` `PutMode::Create` and byte range access.
[^storage-error]: `crates/vertebra-storage/src/store/mod.rs::StorageError` — `StorageError::AlreadyExists` mapping for optimistic metadata commits.
