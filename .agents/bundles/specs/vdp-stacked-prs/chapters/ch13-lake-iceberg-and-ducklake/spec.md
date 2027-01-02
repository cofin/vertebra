---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch13-lake-iceberg-and-ducklake
title: "Pure-Rust Lakehouse Engine: Apache Iceberg and DuckLake"
description: "Add optional companion crate vertebra-lake and core-owned Python package python/vertebra/db/lake/ providing shared Parquet I/O, Apache Iceberg REST and storage catalogs, DuckLake SQL catalogs, metadata-only snapshot projection, and free-threaded PyO3 bindings."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch02-arrow-stream-and-c-abi
  - ch06-storage-enterprise-signing
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "e18e45802"
last_reviewed_commit: "e18e45802"
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T16:52:00Z"
    commit: "e18e45802"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-cargo
    resource: repo:Cargo.toml
    title: "Workspace Arrow pins and shared Rust dependencies"
  - id: root-pyproject
    resource: repo:pyproject.toml
    title: "Root vertebra-core extras, uv sources, and Maturin wheel excludes"
  - id: server-pyproject
    resource: repo:crates/vertebra-http/pyproject.toml
    title: "vertebra-server mirrored extras and db tree exclusion"
  - id: db-lib
    resource: repo:crates/vertebra-db/src/lib.rs
    title: "Shared Arrow FFI, SHM framing, and transport feature exports"
  - id: storage-engine
    resource: repo:crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine
    title: "Multi-backend ObjectStoreEngine range read, multipart, and conditional put APIs"
  - id: duckdb-cargo
    resource: repo:crates/vertebra-duckdb/Cargo.toml
    title: "DuckDB 2.0 crate pin for DuckLake interoperability tests"
  - id: py-arrow
    resource: repo:python/vertebra/db/arrow.py::ArrowCursor
    title: "Zero-copy ArrowCursor and __arrow_c_stream__ integration surface"
  - id: wheel-verify
    resource: repo:tools/scripts/verify_wheels.py::COMPANION_SPECS
    title: "Companion wheel isolation verifier registry"
  - id: extras-check
    resource: repo:tools/scripts/check_extras.py::_resolve_companion_native_module
    title: "Companion native module extras parity resolver"
  - id: runtime-tests
    resource: repo:crates/vertebra-core/src/py_async/tests.rs::format_runtime_thread_name_and_worker_resolution
    title: "Per-wheel runtime thread label length validation (relocated to crates/vertebra-core/src/runtime.rs in ch01:t02)"
tags:
  - lakehouse
  - iceberg
  - ducklake
  - parquet
  - arrow
  - pyo3
  - storage
  - packaging
---

# Pure-Rust Lakehouse Engine: Apache Iceberg and DuckLake (`#728`)

<!-- truth: start -->
- Adds companion crate `crates/vertebra-lake/` keeping default wheels SQL-driver-free (`default = ["pyo3", "iceberg", "ducklake"]`) and core-owned Python package `python/vertebra/db/lake/` (`vertebra.db.lake._native`, extra `vertebra-core[lake]`) with zero new top-level `python/vertebra/` directories.
- Pure-Rust builds (`--no-default-features --features iceberg,ducklake`) link `vertebra-storage` (`default-features = false`) and `vertebra-db` with zero `libpython` symbols and zero `PyInit__native` exports (`build.rs` mandates `CARGO_FEATURE_PYO3` + `CARGO_CFG_UNIX`).
- Shared lakehouse core streams Arrow `RecordBatch`es through `ArrowStreamSource`, Arrow C Data Interface (`FFI_ArrowArrayStream`), and `VTBARROW` SHM over `vertebra-storage` Parquet readers/writers with projection, min/max row-group pruning, Murmur3 bucket transforms, and write-time column statistics.
- Apache Iceberg backend supports REST catalogs (Polaris, Unity Catalog UniForm, BigLake Iceberg, Tabular) and object-store catalogs, Avro manifest lists and manifests, metrics/partition pruning, time travel (`AS OF VERSION` / `AS OF TIMESTAMP`), and atomic Parquet append commits.
- DuckLake backend implements standard SQL catalog tables over Vertebra pure-Rust SQL drivers (opt-in Rust `catalog-*` features; Python local SQLite URIs route through `SyncSQLiteDriver`/`AsyncSQLiteDriver` or stdlib `sqlite3` bridge so default wheels stay SQL-driver-free), Parquet data/delete scans, data inlining plus flush-to-Parquet, ACID SQL snapshot commits, DuckDB 2.0 `ducklake` interop, and zero-copy metadata-only Iceberg <-> DuckLake snapshot projection.
- Packaging manifest edits (`ch13:t04`, `depends_on: ["ch12:t04", ...]`) stack cleanly after `ch12-snowflake-driver-and-wheel` (`wire-platform` matrix `p1: wire` -> `p2: snowflake` -> `p3: lake`), preserving `vertebra-server` exclusion of `python/vertebra/db/**`, sibling companion `**/python/vertebra/db/lake/**` excludes, and isolated `vertebra-lake` wheel contents.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

GitHub issue `#728` requires a native pure-Rust open lakehouse engine inside Vertebra supporting Apache Iceberg and DuckLake tables over existing `vertebra-storage` backends and pure-Rust SQL drivers without depending on JVM runtimes, PyIceberg, or external C libraries.

This chapter introduces `crates/vertebra-lake/` and `python/vertebra/db/lake/` as an optional companion wheel (`vertebra-core[lake]`, `vertebra-lake`). Readers gain format-neutral catalog, snapshot, streaming scan, time-travel, atomic append, and zero-copy Iceberg <-> DuckLake snapshot projection APIs usable from pure Rust and free-threaded Python `3.12`–`3.15t`.

### 1.2 Upstream Dependencies & Stack Order

- **Chapter Dependencies**: Builds on `ch01` optional `pyo3` + workspace Arrow version upgrades, `ch02-arrow-stream-and-c-abi` (`ArrowStreamSource`, `arrow_c_abi::export_stream_ffi`), and `ch06-storage-enterprise-signing` (`vertebra-storage` enterprise signing and conditional puts).
- **Packaging Rebase Order**: Companion wheel manifest edits (`pyproject.toml`[^root-pyproject], `crates/vertebra-http/pyproject.toml`, sibling companion `crates/vertebra-<db>/pyproject.toml`, `Makefile`, `tools/scripts/verify_wheels.py`, `tools/scripts/check_extras.py`, `.github/workflows/release.yaml`, `crates/vertebra-core/src/runtime.rs`[^runtime-tests], `areas.toml`) stack directly after `ch12:t04` (`wire-platform` `p1: wire` -> `p2: snowflake` -> `p3: lake`).

### 1.3 Scoped Codebase Anchors

- **Workspace Cargo & Arrow Pins**: [`Cargo.toml`](../../../../../../Cargo.toml)[^root-cargo] pins workspace `arrow-*` crates (upgraded in `ch01:t01`) and shared `reqwest`, `serde`, `serde_json`, `zstd`, `lz4_flex`, and `flate2` dependencies.
- **Shared Storage & Arrow Bridges**: [`crates/vertebra-storage/src/store/engine.rs`](../../../../../../crates/vertebra-storage/src/store/engine.rs)[^storage-engine] provides `ObjectStoreEngine::{head, get, get_range, put_opts, put_multipart}` with `PutConditionalOptions { if_not_exists, if_match }`. [`crates/vertebra-db/src/lib.rs`](../../../../../../crates/vertebra-db/src/lib.rs)[^db-lib] provides `arrow_ffi`, `arrow_shm::ThresholdArrowBatchWriter`, and `connection::CancelHandle` (plus `ArrowStreamSource` and `arrow_c_abi` from `ch02`).
- **Python Arrow & Wheel Split**: [`python/vertebra/db/arrow.py`](../../../../../../python/vertebra/db/arrow.py)[^py-arrow] defines `ArrowCursor` and `__arrow_c_stream__`. [`crates/vertebra-http/pyproject.toml`](../../../../../../crates/vertebra-http/pyproject.toml)[^server-pyproject] already excludes `**/python/vertebra/db/**`, so `python/vertebra/db/lake/` belongs strictly to `vertebra-core`. [`tools/scripts/verify_wheels.py`](../../../../../../tools/scripts/verify_wheels.py)[^wheel-verify] and [`tools/scripts/check_extras.py`](../../../../../../tools/scripts/check_extras.py)[^extras-check] enforce companion wheel isolation and extras parity.

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Functional Requirements (`L01`–`L06`)

- **L01 (Workspace Dependencies & Core Traits)**: Pin `parquet` to the exact workspace Arrow version from `ch01:t01` and add `apache-avro` in root `Cargo.toml`. Define format-neutral `LakeCatalog`, `LakeTable`, `TableSnapshot`, `ScanFilter`, and `TableScanBuilder` in `crates/vertebra-lake/` streaming Arrow `RecordBatch`es through `ArrowStreamSource`, `FFI_ArrowArrayStream`, and `VTBARROW` SHM.
- **L02 (Shared Parquet Engine & Partitioning)**: Implement `StorageAsyncFileReader` (`AsyncFileReader`) and `ParquetDataFileWriter` over `ObjectStoreEngine` with column projection, row-group and file-level min/max plus null-count pruning, write-time column statistics (`ColumnStats`), and Iceberg-compatible Murmur3 x86_32 (`seed = 0`) bucket/truncate/temporal partition transforms.
- **L03 (Apache Iceberg Backend)**: Implement `#[cfg(feature = "iceberg")]` REST Catalog (Polaris, Unity Catalog UniForm, BigLake Iceberg, Tabular) and object-store/Hadoop catalogs, Avro manifest-list and manifest codecs, two-level partition/metrics pruning, position-delete filtering, time travel (`snapshot_id`, `as_of_timestamp_ms`), and atomic Parquet append commits (`PutMode::Create` / REST optimistic commit).
- **L04 (DuckLake Backend & DuckDB 2.0 Interop)**: Implement `#[cfg(feature = "ducklake")]` standard DuckLake SQL catalog schema over Vertebra pure-Rust SQL drivers (SQLite, PostgreSQL, DuckDB, MySQL, Oracle), Parquet data and delete-file scans on `vertebra-storage`, data inlining and transactional `flush_inlined_data()` to Parquet, ACID SQL snapshot commits, time travel, and DuckDB 2.0 `ducklake` on-disk interoperability tests[^duckdb-cargo].
- **L05 (Metadata-Only Snapshot Projection)**: Implement bidirectional `project_iceberg_to_ducklake` and `project_ducklake_to_iceberg` under `#[cfg(all(feature = "iceberg", feature = "ducklake"))]` rewriting only catalog metadata while pointing to the same Parquet data/delete object keys with zero data-file byte copies.
- **L06 (PyO3 Bindings, Companion Wheel & Docs)**: Expose free-threaded `vertebra.db.lake._native` (`gil_used = false`, runtime thread label `vtb-lake`), Python package `python/vertebra/db/lake/` (`IcebergCatalogConfig`, `DuckLakeCatalogConfig`, sync/async catalog and table APIs, `ArrowCursor` / `__arrow_c_stream__`, `_native.pyi`), full companion wheel wiring across build/CI/test manifests, OKF `lakehouse.md`, and `docs/usage/lakehouse.md`.

### 2.2 Concrete Rust & Python Module Architecture

#### Crate Feature Graph (`crates/vertebra-lake/Cargo.toml`)
- `default = ["pyo3", "iceberg", "ducklake"]` (keeps default wheels SQL-driver-free; Python local SQLite URIs route through `SyncSQLiteDriver`/`AsyncSQLiteDriver` or stdlib `sqlite3` bridge in `ch13:t04`)
- `iceberg = ["dep:apache-avro", "dep:reqwest"]`
- `ducklake = []`
- `catalog-sqlite = ["ducklake", "dep:vertebra-sqlite"]` (optional pure-Rust SQLite catalog backend; enabled for Rust tests via `ENGINE_RS_ARGS_lake := -p vertebra-lake --features catalog-sqlite --locked` in `Makefile` and for lightweight pure-Rust embedding without bundling SQL drivers into default wheels)
- `catalog-postgres = ["ducklake", "dep:vertebra-postgres"]`, `catalog-duckdb = ["ducklake", "dep:vertebra-duckdb"]`, `catalog-mysql = ["ducklake", "dep:vertebra-mysql"]`, `catalog-oracle = ["ducklake", "dep:vertebra-oracle"]` (all linked with `default-features = false` so zero `libpython` or `PyInit__native` symbols leak)
- `pyo3 = ["dep:pyo3", "vertebra-core/pyo3", "vertebra-db/pyo3"]`
- `extension-module = ["pyo3", "pyo3/extension-module"]`
- Explicit integration test feature gates in `crates/vertebra-lake/Cargo.toml`:
  - `[[test]] name = "iceberg_roundtrip"` with `required-features = ["iceberg"]`
  - `[[test]] name = "ducklake_roundtrip"` with `required-features = ["ducklake", "catalog-sqlite"]`
- `vertebra-storage` is linked with `default-features = false`; `vertebra-db` is linked with `default-features = false, features = ["arrow-ffi", "arrow-shm", "runtime", "transport"]`.

#### Shared Format-Neutral Rust Contracts (`crates/vertebra-lake/src/`)
- `error.rs`: `LakeError` (`NotFound`, `Conflict`, `InvalidSchema`, `InvalidInput`, `Unsupported`, `Storage`, `Parquet`, `Avro`, `Catalog`, `Cancelled`).
- `catalog.rs`: `TableIdentifier { namespace: Vec<String>, name: String }`, `TableSnapshot`, `PartitionSpec`, `PartitionField`, `PartitionTransform`, `LakeCatalog` async trait, `LakeTable` async trait.
- `scan.rs`: `ScalarValue`, `ScanFilter`, `TableScanBuilder` (`select_columns`, `filter`, `snapshot_id`, `as_of_timestamp_ms`, `batch_size`, `limit`, `to_arrow_stream`, `to_c_stream`, `to_shm_ipc`).
- `parquet_io.rs`: `StorageAsyncFileReader`, `ColumnStats`, `WrittenDataFile`, `ParquetDataFileWriter`, `prune_row_groups`, `prune_data_files`.
- `partition.rs`: `murmur3_x86_32`, `iceberg_bucket_hash`, `apply_partition_transform`.
- `iceberg/`: `metadata.rs`, `manifest.rs`, `pruning.rs`, `rest.rs`, `storage_catalog.rs`, `table.rs`.
- `ducklake/`: `sql_backend.rs` (`DuckLakeSqlDialect`, `DuckLakeSqlBackend`), `schema.rs`, `catalog.rs`, `table.rs`, `projection.rs`.
- `py.rs` (`#[cfg(feature = "pyo3")]`): `#[pymodule(name = "_native", gil_used = false)]` registering `RuntimeConfig { label: "lake", .. }` (`vtb-lake`) and immutable frozen PyClasses `SyncLakeCatalog`, `AsyncLakeCatalog`, `SyncLakeTable`, `AsyncLakeTable`, `LakeSnapshot`, `LakeArrowStream`.

#### Python Public Package (`python/vertebra/db/lake/`)
- `config.py`: `IcebergCatalogConfig` (REST URI, warehouse, OAuth2/Bearer/SigV4 auth, storage options, object-store catalog mode), `DuckLakeCatalogConfig` (metadata SQL driver or URL, data storage URI/options, `data_inlining_row_limit`), `LakeScanOptions`, `LakeWriteOptions`.
- `catalog.py`: `SyncLakeCatalog`, `AsyncLakeCatalog`, `SyncLakeTable`, `AsyncLakeTable`, `TableSnapshot`, `project_iceberg_to_ducklake`, `project_ducklake_to_iceberg`; lazy-loads `vertebra.db.lake._native` via `ensure_module(..., package="vertebra-core[lake]", extra="lake")`.
- `_native.pyi`: Strict typing stub shipped inside `vertebra-lake` wheel and checked by `mypy.stubtest`.

### Non-Goals / Out-of-Scope

- No new top-level `python/vertebra/` directory (module stays strictly at `python/vertebra/db/lake/`).
- No C++ DuckDB static linkage (`libduckdb`) inside the default `vertebra-lake` wheel; DuckDB 2.0 interop uses opt-in `catalog-duckdb` feature or dev-dependency plus Python driver bridge.
- No Spark/JVM Iceberg catalog connectors (Hive Metastore Thrift, Glue SDK); REST Catalog + object-store catalog cover Polaris, Unity Catalog UniForm, BigLake Iceberg, Tabular, and S3/GCS/Azure/OCI/local storage.
- No DataFusion `SessionContext` registration in this chapter (owned by `ch16-datafusion-federation`).

### Failure Modes & Invariants

- **Pure-Rust Link Purity**: `cargo check -p vertebra-lake --no-default-features --features iceberg,ducklake` must emit zero `PyInit__native` symbols and link zero `libpython` shared objects.
- **Optimistic Concurrency Safety**: Concurrent Iceberg commits must fail closed with `LakeError::Conflict` on REST `409` or `StorageError::AlreadyExists` (`PutMode::Create`); concurrent DuckLake commits must roll back and raise `LakeError::Conflict` on snapshot primary-key collision.
- **Zero-Copy Projection Integrity**: `project_ducklake_to_iceberg` must refuse un-flushed inlined DuckLake rows with `LakeError::Unsupported` unless the caller explicitly passes `flush_inlined = true`, guaranteeing projected Iceberg snapshots never silently drop rows or copy Parquet data files.
- **Free-Threaded GIL & Wheel Isolation**: `vertebra.db.lake._native` must declare `gil_used = false`, detach from Python across all blocking I/O, ship only `_native.<ext>` + `_native.pyi` inside `vertebra-lake-*.whl`, and stay absent from `vertebra-core` and `vertebra-server` wheels.

## 3. Documentation & OKF Knowledge Plan

Status: [11/11 files documented]

| Target File | Kind | Task | Summary of Update |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/lakehouse.md` | OKF (new) | `ch13:t04` | Document `vertebra-lake` Parquet engine, Iceberg REST/storage catalogs, DuckLake SQL catalog, DuckDB 2.0 interop, and zero-copy projection. |
| `.agents/bundles/knowledge/domains/index.md` | OKF | `ch13:t04` | Register `data/lakehouse.md` in the domains catalog index. |
| `.agents/bundles/knowledge/index.md` | OKF | `ch13:t04` | Register `domains/data/lakehouse.md` in the nested knowledge catalog. |
| `.agents/bundles/index.md` | OKF | `ch13:t04` | Register `vertebra-lake` / `lakehouse.md` in the root OKF bundle index if enumerated. |
| `.agents/bundles/product/tech-stack.md` | OKF | `ch13:t04` | Record `vertebra-lake`, workspace `parquet`/`apache-avro` crates, and `vertebra-core[lake]` extra. |
| `.agents/bundles/knowledge/domains/frontend/packaging-and-pgo.md` | OKF | `ch13:t04` | Update companion wheel inventory and `release.yaml` `wire-platform` matrix (`p3`) to include `vertebra-lake` (`vertebra.db.lake._native`). |
| `AGENTS.md` | Agent Docs | `ch13:t04` | Update PyO3 extension crate count and inventory to include `vertebra-lake` (`vertebra.db.lake._native`). |
| `.agents/skills/review-pyo3-bridge/SKILL.md` | Review Skill | `ch13:t04` | Update PyO3 extension crate count, stub inventory, and focused test command to include `vertebra-lake`. |
| `docs/usage/lakehouse.md` | User Docs (new) | `ch13:t04` | Cold-reader guide for Iceberg, DuckLake, time travel, inlining, Arrow/Polars/SHM scans, and metadata projection. |
| `docs/usage/index.md` | User Docs | `ch13:t04` | Add `Lakehouse (Iceberg & DuckLake)` entry under Databases and analytics. |
| `zensical.toml` | User Docs | `ch13:t04` | Wire `docs/usage/lakehouse.md` under `"Databases"` navigation. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Task ID | Verification Strategy |
| --- | --- | --- |
| `L01`, `L02` | `ch13:t01` | Pure-Rust `cargo test -p vertebra-lake --no-default-features --features iceberg,ducklake` covering Murmur3 vectors, Parquet write/read, projection, row-group pruning, `ArrowStreamSource`, C ABI, and `VTBARROW` SHM |
| `L03` | `ch13:t02` | Loopback mock Iceberg REST Catalog + `Memory`/`Local` object-store tests for Avro manifests, metrics pruning, position deletes, time travel, vended creds, and `409`/`AlreadyExists` conflicts |
| `L04`, `L05` | `ch13:t03` | SQLite-backed DuckLake ACID commit/inline/flush/delete/time-travel tests, 5-dialect SQL generation tests, DuckDB 2.0 `ducklake` on-disk interop test, and zero-data-copy Iceberg <-> DuckLake projection tests |
| `L06` | `ch13:t04` | `mypy.stubtest vertebra.db.lake._native`, `check_extras.py`, `check_package_metadata.py`, GIL/immutable-type tests, Python lakehouse unit suite, `make review-check`, and `flow okf validate --strict --json` |

## 5. Implementation Plan

- [x] [e18e458] `ch13:t01` — Add `parquet`/`apache-avro` workspace pins and build `vertebra-lake` core traits, Parquet I/O, pruning, and Murmur3 transforms (`tasks/t01-lakehouse-core-and-parquet-engine.md`)
- [x] [e18e458] `ch13:t02` — Implement Apache Iceberg REST and object-store catalogs, Avro manifests, pruning, time travel, and atomic append (`tasks/t02-apache-iceberg-backend.md`)
- [x] [e18e458] `ch13:t03` — Implement DuckLake SQL catalog, data inlining, DuckDB 2.0 interop, and metadata-only Iceberg <-> DuckLake projection (`tasks/t03-ducklake-backend-and-projection.md`)
- [x] [e18e458] `ch13:t04` — Add PyO3 bindings, `python/vertebra/db/lake/`, companion wheel manifests, tests, OKF chapter, and user docs (`tasks/t04-pyo3-bindings-packaging-and-docs.md`)

### Fast Chapter Check (`< 60s`)

```bash
cargo fmt --all -- --check && cargo check -p vertebra-lake --no-default-features --features iceberg,ducklake && cargo test -p vertebra-lake --lib --no-default-features --features iceberg,ducklake,catalog-sqlite && uv run --no-sync ruff check python/vertebra/db/lake tests/unit/db/lake && uv run --no-sync pytest tests/unit/db/lake tests/unit/test_freethreaded_gil.py tests/unit/db/test_optional_driver_wheels.py tests/unit/build/packaging/test_extension_wheels.py -k "lake or isolation or gil" -q --tb=short && uv run --no-sync python tools/scripts/check_extras.py && uv run --no-sync python tools/scripts/check_package_metadata.py && make review-check
```

At PR closeout after building the native extension (`make dev-ext EXT=lake`), run `mypy.stubtest vertebra.db.lake._native`, `make lake-wheel-check`, and `flow okf validate --strict --json` per [`knowledge/workflow.md`](../../../../knowledge/workflow.md).

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "e18e45802"`, `last_reviewed_commit: "e18e45802"`).
- **Progress**: `4/4` tasks completed (`ch13:t01`..`ch13:t04` at `e18e45802`).
- **Next Active Task**: None (chapter completed and reviewed).

[^root-cargo]: `Cargo.toml` — Workspace Arrow pins and shared Rust dependencies.
[^root-pyproject]: `pyproject.toml` — Root `vertebra-core` extras, `uv` sources, and Maturin wheel excludes.
[^server-pyproject]: `crates/vertebra-http/pyproject.toml` — `vertebra-server` mirrored extras and `db` tree exclusion.
[^db-lib]: `crates/vertebra-db/src/lib.rs` — Shared Arrow FFI, SHM framing, and transport feature exports.
[^storage-engine]: `crates/vertebra-storage/src/store/engine.rs::ObjectStoreEngine` — Multi-backend `ObjectStoreEngine` range read, multipart, and conditional put APIs.
[^duckdb-cargo]: `crates/vertebra-duckdb/Cargo.toml` — DuckDB 2.0 crate pin for DuckLake interoperability tests.
[^py-arrow]: `python/vertebra/db/arrow.py::ArrowCursor` — Zero-copy `ArrowCursor` and `__arrow_c_stream__` integration surface.
[^wheel-verify]: `tools/scripts/verify_wheels.py::COMPANION_SPECS` — Companion wheel isolation verifier registry.
[^extras-check]: `tools/scripts/check_extras.py::_resolve_companion_native_module` — Companion native module extras parity resolver.
[^runtime-tests]: `crates/vertebra-core/src/py_async/tests.rs::format_runtime_thread_name_and_worker_resolution` — Per-wheel runtime thread label length validation (relocated to `crates/vertebra-core/src/runtime.rs` in `ch01:t02`).
