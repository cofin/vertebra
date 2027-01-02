---
type: Task
id: "ch02:t02"
chapter_id: ch02-arrow-stream-and-c-abi
title: "Implement pure-Rust Arrow C Data Interface and raw IPC Bytes boundaries"
description: "Add crates/vertebra-db/src/arrow_c_abi.rs exposing pure-Rust FFI_ArrowArray/FFI_ArrowSchema/FFI_ArrowArrayStream export and import plus raw Arrow IPC Bytes boundaries with zero pyo3 dependencies and leak/drop/nested-type tests."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch02:t01"
read_set:
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/arrow_ffi.rs
  - crates/vertebra-db/src/arrow_shm.rs
files:
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/arrow_c_abi.rs
tests:
  - crates/vertebra-db/src/arrow_c_abi.rs
estimated_loc: 380
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "05742f0d7"
last_verified_at: "2027-01-02T01:45:00Z"
last_verified_commit: "05742f0d7"
verification_evidence: "cargo test -p vertebra-db --no-default-features --features arrow-ffi arrow_c_abi (5/5) + cargo clippy --all-targets -- -D warnings"
sources:
  - id: db-cargo
    resource: repo:crates/vertebra-db/Cargo.toml
    title: "vertebra-db arrow-ffi feature and arrow-* dependencies"
  - id: db-lib
    resource: repo:crates/vertebra-db/src/lib.rs
    title: "vertebra-db public re-exports"
  - id: db-arrow-ffi
    resource: repo:crates/vertebra-db/src/arrow_ffi.rs::scan_arrow_ipc_stream
    title: "Existing Arrow IPC frame scanner and FFI helpers"
  - id: db-arrow-shm
    resource: repo:crates/vertebra-db/src/arrow_shm.rs::ThresholdArrowBatchWriter
    title: "Arrow IPC stream writer conventions in vertebra-db"
tags:
  - arrow
  - c-data-interface
  - ffi
  - ipc
  - pure-rust
---

# `ch02:t02` — Pure-Rust Arrow C Data Interface & Raw IPC `Bytes` (`arrow_c_abi.rs`)

## Objective & Scope Boundary

Decouple downstream Rust consumers (including crates pinned to different `arrow-*` major versions) from Vertebra's internal Arrow crate version by exposing pure-Rust Arrow C Data Interface, C Stream Interface, and raw Arrow IPC `Bytes` boundaries in `vertebra-db` with zero `pyo3`.

- **In scope**: Creating `crates/vertebra-db/src/arrow_c_abi.rs` (gated on `#[cfg(feature = "arrow-ffi")]`), re-exporting its public types and functions from `crates/vertebra-db/src/lib.rs`, and adding thorough round-trip, nested-type, schema-metadata, malformed-input, and early-drop leak tests runnable via `--no-default-features --features arrow-ffi`.
- **Out of scope**: Modifying `pyo3` PyCapsule extraction in `crates/vertebra-db/src/arrow_ffi.rs` (`try_extract_arrow_ffi` remains unchanged for Python callers) or adding LZ4/ZSTD IPC decompression (`ch10`).

## Bounded Read Manifest

- `crates/vertebra-db/Cargo.toml`[^db-cargo]
- `crates/vertebra-db/src/lib.rs`[^db-lib]
- `crates/vertebra-db/src/arrow_ffi.rs`[^db-arrow-ffi]
- `crates/vertebra-db/src/arrow_shm.rs`[^db-arrow-shm]

## Symbol & Signature Contracts

Re-export `FFI_ArrowArray`, `FFI_ArrowSchema`, and `FFI_ArrowArrayStream` alongside these functions in `crates/vertebra-db/src/arrow_c_abi.rs` (all matching [`spec.md`](../spec.md) §2.2):

- `pub fn export_record_batch_ffi(batch: &RecordBatch) -> Result<(FFI_ArrowArray, FFI_ArrowSchema), TransportError>`
  - Converts `batch` into a `StructArray` (`ArrayData`), calls `arrow_array::ffi::to_ffi`, and builds `FFI_ArrowSchema` from `Field::new("", DataType::Struct(schema.fields().clone()), false).with_metadata(schema.metadata().clone())` so schema-level metadata survives C ABI export.
- `pub unsafe fn import_record_batch_ffi(array: FFI_ArrowArray, schema: &FFI_ArrowSchema) -> Result<RecordBatch, TransportError>`
  - Caller safety contract: `array` and `schema` must originate from a valid Arrow C Data Interface producer with compatible memory layouts. Validates `!array.is_released()` and `schema.release().is_some()`, parses `Field::try_from(schema)`, requires top-level `DataType::Struct(fields)`, imports via `from_ffi_and_data_type`, rejects top-level `array_data.null_count() > 0`, and reconstructs `RecordBatch::try_new_with_options` preserving schema metadata and `row_count`.
- `pub fn export_stream_ffi(source: Box<dyn ArrowStreamSource>) -> FFI_ArrowArrayStream`
  - Wraps `ArrowStreamBlockingReader::new(source)` into `FFI_ArrowArrayStream::new(Box::new(reader))`.
- `pub fn import_stream_ffi(stream: FFI_ArrowArrayStream) -> Result<Box<dyn ArrowStreamSource>, TransportError>`
  - Validates the stream via `RecordBatchStreamReader::try_new(stream)` and wraps it in a `Send` `FfiArrowStreamSource` implementing `ArrowStreamSource` by dispatching each blocking `RecordBatchStreamReader::next()` step via `crate::runtime::runtime_handle().spawn_blocking` (preventing `current_thread` Tokio starvation/deadlock), marking the stream exhausted on error, and dropping the reader synchronously when idle.
- Raw Arrow IPC `Bytes` boundaries:
  - `pub fn encode_batches_to_ipc_bytes(schema: &Schema, batches: &[RecordBatch]) -> Result<Bytes, TransportError>`
  - `pub async fn collect_stream_to_ipc_bytes(source: &mut dyn ArrowStreamSource) -> Result<Bytes, TransportError>`
  - `pub fn decode_ipc_bytes_to_stream(payload: Bytes) -> Result<Box<dyn ArrowStreamSource>, TransportError>` (runs `crate::arrow_ffi::scan_arrow_ipc_stream(&payload)` before opening `arrow_ipc::reader::StreamReader::try_new(Cursor::new(payload), None)`).

## Edge Cases & Error Semantics

- **Already-Released FFI Structs**: Passing `FFI_ArrowArray::empty()`, `FFI_ArrowSchema::empty()`, or `FFI_ArrowArrayStream::empty()` returns `Err(TransportError::InvalidConfig(...))` without dereferencing null callbacks or double-releasing.
- **Non-Struct Top-Level Schema**: Passing a primitive array (e.g. `Int64`) to `import_record_batch_ffi` returns `Err(TransportError::InvalidConfig(...))` instead of panicking.
- **Zero-Row and Zero-Column Batches**: `RecordBatch::new_empty(schema)` and row-only batches preserve exact `schema` metadata and `num_rows()` across both C Data Interface and IPC `Bytes` round-trips.
- **Early Stream Drop & Leak Prevention**: Dropping `FFI_ArrowArrayStream` (or an imported `Box<dyn ArrowStreamSource>`) after consuming 0 or 1 of N batches must run the C stream `release` callback exactly once and drop the producer `ArrowStreamSource` (verified via an `Arc<AtomicBool>` drop guard).
- **Schema Metadata Preservation**: Both field-level metadata (e.g. `ARROW:extension:name`) and top-level `Schema` metadata must survive `export_record_batch_ffi` -> `import_record_batch_ffi` and `export_stream_ffi` -> `import_stream_ffi`.
- **Unsafe Discipline**: Every `unsafe` block (if any) must carry a `// SAFETY:` comment and pass workspace `unsafe_op_in_unsafe_fn = "deny"` and Clippy `-D warnings`.

## Public-Seam Test Blueprint

- `roundtrip_record_batch_ffi_primitives_nested_and_metadata` — verifies `Int64`, `Utf8`, nullable `Decimal128(18, 4)`, `Timestamp(Microsecond, Some("UTC"))`, `FixedSizeBinary(16)` with extension metadata, `List<Int32>`, `Struct`, `Map`, `Dictionary<Int32, Utf8>`, and top-level schema metadata.
- `roundtrip_stream_ffi_multi_batch_and_empty_stream` — tests `export_stream_ffi` -> `import_stream_ffi` over multi-batch and 0-batch streams.
- `stream_ffi_early_drop_releases_producer_without_leak` — wraps a producer holding an `Arc<AtomicBool>` drop guard, reads 1 of 5 batches across `FFI_ArrowArrayStream`, drops the stream, and asserts `dropped.load(Ordering::SeqCst)`.
- `rejects_released_ffi_and_non_struct_schema` — asserts `Err(TransportError::InvalidConfig(_))` on empty/released `FFI_ArrowArray`, `FFI_ArrowSchema`, `FFI_ArrowArrayStream`, and primitive schemas.
- `ipc_bytes_roundtrip_and_truncated_rejection` — tests `encode_batches_to_ipc_bytes`, `collect_stream_to_ipc_bytes`, `decode_ipc_bytes_to_stream`, and rejection of empty/truncated IPC `Bytes`.

## Verification

```bash
cargo test -p vertebra-db --no-default-features --features arrow-ffi arrow_c_abi --quiet && cargo clippy -p vertebra-db --no-default-features --features arrow-ffi --all-targets -- -D warnings
```

## Acceptance Criteria

- `crates/vertebra-db/src/arrow_c_abi.rs` compiles and passes all unit tests under `--no-default-features --features arrow-ffi` with zero `pyo3`.
- Nested Arrow types, extension metadata, top-level schema metadata, and zero-row streams round-trip losslessly across both C Data Interface and raw IPC `Bytes`.
- Early stream drop releases producer resources cleanly with zero leaks, and malformed/released FFI inputs return typed `TransportError` errors.

## Notes & Discoveries

- `arrow_array::StructArray::from(batch)` drops top-level `Schema` metadata unless `FFI_ArrowSchema` is constructed from a top-level `Field` carrying `schema.metadata().clone()`; preserve it explicitly in `export_record_batch_ffi`.

[^db-cargo]: `crates/vertebra-db/Cargo.toml` — `vertebra-db` `arrow-ffi` feature and `arrow-*` dependencies.
[^db-lib]: `crates/vertebra-db/src/lib.rs` — `vertebra-db` public re-exports.
[^db-arrow-ffi]: `crates/vertebra-db/src/arrow_ffi.rs::scan_arrow_ipc_stream` — Existing Arrow IPC frame scanner and FFI helpers.
[^db-arrow-shm]: `crates/vertebra-db/src/arrow_shm.rs::ThresholdArrowBatchWriter` — Arrow IPC stream writer conventions in `vertebra-db`.
