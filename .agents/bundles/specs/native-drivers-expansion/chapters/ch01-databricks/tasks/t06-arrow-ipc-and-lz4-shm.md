---
type: Task
id: "ch01-databricks:t06"
chapter_id: ch01-databricks
title: "Implement Arrow IPC framing, LZ4_FRAME decompression, and SHM writer"
description: "Decompress LZ4_FRAME Arrow stream chunks, write unregistered VTBARROW shared-memory regions with zero-row schema preservation, and decode Arrow rows."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t05"
read_set:
  - "src/rs/vertebra-bigquery/src/arrow_ipc.rs:52-86"
  - "src/rs/vertebra-db/src/arrow_shm.rs:1-30"
  - "src/rs/vertebra-databricks/src/codec.rs:1-90"
files:
  - src/rs/vertebra-databricks/src/arrow_ipc.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/arrow_ipc.rs
estimated_loc: 230
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-arrow
    resource: src/rs/vertebra-bigquery/src/arrow_ipc.rs
    title: "Reference unregistered ShmArrowStreamWriter flow"
  - id: db-arrow-shm
    resource: src/rs/vertebra-db/src/arrow_shm.rs
    title: "Shared VTBARROW framing and EOS marker"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Shared-memory region ownership contract"
tags:
  - databricks
  - arrow
  - shm
  - lz4
  - rust
---

# Implement Arrow IPC framing, LZ4_FRAME decompression, and SHM writer

## Objective & Scope Boundary

Create `src/rs/vertebra-databricks/src/arrow_ipc.rs` to decompress `LZ4_FRAME` Arrow IPC chunks and emit unregistered `/vtb-dbx-*` shared-memory `ShmRegion` cursors via `ShmArrowStreamWriter`. It also preserves Arrow schemas on zero-row results and decodes Arrow batches into `Vec<Vec<DatabricksCellValue>>` (`REQ-03`, `REQ-11`).

Add `pub mod arrow_ipc;` to `src/rs/vertebra-databricks/src/lib.rs`. Do not add HTTP calls here.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/arrow_ipc.rs:52-86` — `next_shm_name` and `write_read_rows_batches_to_shm` pattern.
- `src/rs/vertebra-db/src/arrow_shm.rs:1-30` — `VTBARROW` header and `ARROW_IPC_EOS_MARKER`.
- `src/rs/vertebra-databricks/src/codec.rs:1-90` — `DatabricksColumnSchema` and `DatabricksCellValue`.

## Symbol & Signature Contracts

- `pub const DEFAULT_SHM_INITIAL_CAPACITY: usize = 64 * 1024;`
- `pub const DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES: usize = 512 * 1024 * 1024;` (`512 MiB` safety ceiling per chunk).
- `pub fn next_databricks_shm_name() -> String` (`next_shm_name("/vtb-dbx", '-')`).
- `pub fn decompress_lz4_frame(compressed: &[u8], max_bytes: usize) -> Result<Vec<u8>, DatabricksError>`:
  - Uses `lz4_flex::frame::FrameDecoder` wrapped in `std::io::Read::take((max_bytes as u64).saturating_add(1))`.
  - Returns `DatabricksError::Codec` if output exceeds `max_bytes` or frame checksum/header is invalid.
- `pub fn arrow_schema_from_columns(columns: &[DatabricksColumnSchema]) -> arrow_schema::Schema`:
  - Maps Databricks `type_name` scalars: `BOOLEAN` -> `Boolean`, `BYTE` -> `Int8`, `SHORT` -> `Int16`, `INT` -> `Int32`, `LONG` -> `Int64`, `FLOAT` -> `Float32`, `DOUBLE` -> `Float64`.
  - Maps `DECIMAL` -> `Decimal128(precision, scale)` (default `38, 10`, fallback `Utf8`), `BINARY` -> `Binary`, `DATE` -> `Date32`, `NULL`/`VOID` -> `Null`.
  - Maps `TIMESTAMP` -> `Timestamp(Microsecond, Some("UTC"))`, `TIMESTAMP_NTZ` -> `Timestamp(Microsecond, None)`.
  - Maps all remaining types (`STRING`, `CHAR`, `VARCHAR`, `ARRAY`, `MAP`, `STRUCT`, `INTERVAL`, `VARIANT`) to `Utf8`.
- `pub fn encode_empty_schema_ipc(schema: &arrow_schema::Schema) -> Result<Vec<u8>, DatabricksError>`:
  - Serializes `Schema` message and `ARROW_IPC_EOS_MARKER` via `arrow_ipc::writer::StreamWriter`.
- `pub fn write_arrow_streams_to_shm(fallback_columns: &[DatabricksColumnSchema], ipc_streams: &[Bytes]) -> Result<(String, usize, usize, Arc<ShmRegion>), DatabricksError>`:
  - Reads each non-empty `ipc_streams` element via `arrow_ipc::reader::StreamReader::try_new`.
  - When all streams are empty (or `ipc_streams.is_empty()`), builds schema from `arrow_schema_from_columns(fallback_columns)`, emits a zero-row IPC stream (`Schema` + EOS), and returns `row_count = 0`.
  - When one or more streams carry a schema, verifies subsequent stream field counts match, streams every `RecordBatch` into a single `StreamWriter` buffer or directly into `ShmArrowStreamWriter`, and finishes via `finish_unregistered()`.
  - Returns `(shm_name, byte_len, total_rows, region)`.
- `pub fn write_inline_result_to_shm(schema: &[DatabricksColumnSchema], rows: &[Vec<DatabricksCellValue>]) -> Result<(String, usize, usize, Arc<ShmRegion>), DatabricksError>`:
  - Converts inline `DatabricksCellValue` rows into a typed `RecordBatch` matching `arrow_schema_from_columns(schema)` (with zero-row schema preservation when `rows.is_empty()`) and writes to unregistered `ShmRegion`.
- `pub fn arrow_streams_to_rows(ipc_streams: &[Bytes]) -> Result<(Vec<DatabricksColumnSchema>, Vec<Vec<DatabricksCellValue>>), DatabricksError>`:
  - Reads `RecordBatch` columns (`Boolean`, `Int8`..`Int64`, `UInt8`..`UInt64`, `Float32`, `Float64`, `Utf8`, `LargeUtf8`, `Binary`, `LargeBinary`, `Decimal128`, `Date32`, `Timestamp`, `Null`, complex types formatted as JSON/string) into `DatabricksCellValue` rows.

## Edge Cases & Error Semantics

- Multiple external-link chunks in Databricks each begin with their own independent Arrow IPC `Schema` header; `write_arrow_streams_to_shm` emits exactly ONE unified Arrow IPC `Schema` header followed by all concatenated `RecordBatch` messages and one trailing EOS marker.
- Corrupted `LZ4_FRAME` payload or decompressed size exceeding `max_bytes` fails with `DatabricksError::Codec` without panicking.
- Schema field count mismatch across chunks fails with `DatabricksError::Codec`.
- Zero-row results with non-empty `fallback_columns` preserve column names and Arrow data types when read back via `StreamReader`.
- All created test `ShmRegion` values drop cleanly (leaving zero lingering `/dev/shm/vtb-dbx-*` files).

## Public-Seam Test Blueprint

- `decompress_lz4_frame`: valid compressed payload round-trips; truncated frame fails with `Codec`; payload exceeding small `max_bytes` limit fails with `Codec`.
- `write_arrow_streams_to_shm` with two separate IPC streams (each having its own schema header) yields one valid concatenated `VTBARROW` stream readable by `StreamReader` with combined `row_count`.
- `write_arrow_streams_to_shm` with empty `ipc_streams` and 3 `DatabricksColumnSchema` fields produces `row_count == 0` and preserves all 3 field names and Arrow types.
- `write_inline_result_to_shm` round-trips booleans, ints, floats, strings, binary, and nulls plus empty row list.
- `arrow_streams_to_rows` decodes typed Arrow columns including nulls, `Decimal128`, `Date32`, and `Timestamp`.

## Verification

Run the `arrow_ipc` unit tests in `vertebra-databricks`.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib arrow_ipc --quiet
```

## Acceptance Criteria

- Multi-chunk `LZ4_FRAME` Arrow streams concatenate into one valid unregistered `VTBARROW` `ShmRegion`.
- Zero-row queries preserve explicit Arrow schema metadata.
- Oversized or corrupt LZ4 frames return `DatabricksError::Codec`.
- All unit tests pass cleanly with zero leaked shared-memory regions.

## Notes & Discoveries

- Databricks external link chunks may each embed their own Arrow IPC schema message, so parsing through `StreamReader` and re-emitting under one unified schema avoids invalid double-schema streams for PyArrow consumers.

[^bigquery-arrow]: `src/rs/vertebra-bigquery/src/arrow_ipc.rs` — Reference `ShmArrowStreamWriter` helper.
[^db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs` — Shared `VTBARROW` framing.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — SHM ownership rules.
