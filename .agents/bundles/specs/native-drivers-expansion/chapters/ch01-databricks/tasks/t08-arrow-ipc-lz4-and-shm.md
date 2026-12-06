---
type: Task
id: "ch01-databricks:t08"
chapter_id: ch01-databricks
title: "Implement LZ4 decompression and streaming Arrow SHM writer"
description: "Decompress LZ4_FRAME Arrow chunks, map Databricks types to Arrow, and stream multi-chunk IPC messages directly into one unregistered shared-memory region without re-parsing matching record batches."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t07"
read_set:
  - "src/rs/vertebra-bigquery/src/arrow_ipc.rs:52-86"
  - "src/rs/vertebra-db/src/arrow_shm.rs:1-30"
  - "src/rs/vertebra-db/src/arrow_shm.rs:268-440"
  - "src/rs/vertebra-db/src/py_broker.rs:9-25"
  - "src/rs/vertebra-databricks/src/codec.rs:1-90"
files:
  - src/rs/vertebra-databricks/src/arrow_ipc.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/arrow_ipc.rs
estimated_loc: 290
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
    title: "VTBARROW framing, EOS marker, and ShmArrowStreamWriter"
  - id: db-py-broker
    resource: src/rs/vertebra-db/src/py_broker.rs
    title: "next_shm_name and FREE_THREADED"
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

# Implement LZ4 decompression and streaming Arrow SHM writer

## Objective & Scope Boundary

Add `src/arrow_ipc.rs` to decompress `LZ4_FRAME` chunks and stream one or more Arrow IPC streams directly into one unregistered `/vtb-dbx-*` `ShmRegion` via `ShmArrowStreamWriter` (`REQ-03`, `REQ-11`) [^db-arrow-shm] [^adr-004].

Add `pub mod arrow_ipc;` to `src/lib.rs`. Inline rows and row decoding belong to `t09`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/arrow_ipc.rs:52-86` — `next_shm_name` use and SHM write pattern [^bigquery-arrow].
- `src/rs/vertebra-db/src/arrow_shm.rs:1-30` — `VTBARROW` header and `ARROW_IPC_EOS_MARKER` [^db-arrow-shm].
- `src/rs/vertebra-db/src/arrow_shm.rs:268-440` — `ShmArrowStreamWriter::create`, `append_ipc_frame`, `append_raw_stream_chunk`, `finish_unregistered`.
- `src/rs/vertebra-db/src/py_broker.rs:9-25` — `next_shm_name(prefix, separator)` [^db-py-broker].
- `src/rs/vertebra-databricks/src/codec.rs:1-90` — `DatabricksColumnSchema`.

## Symbol & Signature Contracts

- `pub const DEFAULT_SHM_INITIAL_CAPACITY: usize = 64 * 1024;`
- `pub const DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES: usize = 512 * 1024 * 1024;`
- `pub fn next_databricks_shm_name() -> String` returns `next_shm_name("/vtb-dbx", '-')` [^db-py-broker].
- `pub fn decompress_lz4_frame(compressed: &[u8], max_bytes: usize) -> Result<Vec<u8>, DatabricksError>` reads `lz4_flex::frame::FrameDecoder` through `Read::take(max_bytes + 1)`.
- `pub fn arrow_schema_from_columns(columns: &[DatabricksColumnSchema]) -> arrow_schema::Schema`.
- `pub fn encode_empty_schema_ipc(schema: &Schema) -> Result<Vec<u8>, DatabricksError>` writes `Schema` plus EOS with `StreamWriter`.
- `pub struct DatabricksArrowShmStream`: streaming builder wrapping `ShmArrowStreamWriter` so `t11` and `t16` stream decompressed `LZ4_FRAME` chunks directly into shared memory without accumulating every chunk in a `Vec<Bytes>`:
  - `pub fn new(fallback_columns: &[DatabricksColumnSchema]) -> Result<Self, DatabricksError>`
  - `pub fn append_ipc_stream(&mut self, ipc_bytes: &[u8], known_row_count: Option<usize>) -> Result<(), DatabricksError>`
  - `pub fn append_compressed_or_raw(&mut self, bytes: &[u8], lz4_compressed: bool, known_row_count: Option<usize>) -> Result<(), DatabricksError>`
  - `pub fn finish(self) -> Result<(String, usize, usize, Arc<ShmRegion>), DatabricksError>` returning `(shm_name, byte_len, total_rows, region)`.
- `pub fn write_arrow_streams_to_shm(fallback_columns: &[DatabricksColumnSchema], ipc_streams: &[Bytes]) -> Result<(String, usize, usize, Arc<ShmRegion>), DatabricksError>` delegates to `DatabricksArrowShmStream`.

## Edge Cases & Error Semantics

- **Direct raw IPC framing (zero re-parse fast path):** each Arrow IPC stream consists of framed messages (`0xFFFF_FFFF` continuation + 4-byte metadata length + flatbuffer metadata + body, terminated by EOS `0xFFFF_FFFF 0x0000_0000`). On the first non-empty chunk, write the `Schema` message and subsequent `RecordBatch`/`DictionaryBatch` messages directly into `ShmArrowStreamWriter` (stripping trailing EOS) and retain the canonical schema bytes (and field count). On subsequent chunks, verify the leading `Schema` message matches the first chunk (exact schema message bytes or equivalent parsed `Schema` with equal field count), then strip the repeated leading `Schema` message and trailing EOS and append the raw IPC record-batch message bytes directly into `ShmArrowStreamWriter` without re-parsing via `StreamReader` or re-encoding via `StreamWriter`.
- Row counts come from the `RecordBatch` flatbuffer header (`length`) or `known_row_count` without materializing Arrow arrays.
- Type mapping: `BOOLEAN` `Boolean`; `BYTE` `Int8`; `SHORT` `Int16`; `INT` `Int32`; `LONG` `Int64`; `FLOAT` `Float32`; `DOUBLE` `Float64`; `DECIMAL` `Decimal128(p, s)` (default `38, 10`); `BINARY` `Binary`; `DATE` `Date32`; `NULL`/`VOID` `Null`; `TIMESTAMP` `Timestamp(Microsecond, Some("UTC"))`; `TIMESTAMP_NTZ` `Timestamp(Microsecond, None)`; everything else `Utf8`.
- Field count mismatch between chunks returns `Codec`.
- No non-empty streams: write `Schema` from `fallback_columns` plus EOS and return `total_rows = 0`.
- Corrupt frames, truncated IPC messages, or output above `max_bytes` return `Codec` without panicking.
- Test regions drop cleanly and leave no `/dev/shm/vtb-dbx-*` files [^adr-004].

## Public-Seam Test Blueprint

- `decompress_lz4_frame`: round trip, truncated frame, and output above a small `max_bytes`.
- Streaming two chunks with matching schema headers through `DatabricksArrowShmStream` emits one `Schema`, both `RecordBatch` frames, and one EOS readable by `StreamReader` with the combined row count.
- Streaming `LZ4_FRAME`-compressed chunks directly into `DatabricksArrowShmStream` matches uncompressed output.
- Empty input with 3 fallback columns gives `total_rows == 0` and preserves 3 names and Arrow types.
- Mismatched field counts across chunks return `Codec`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib arrow_ipc:: --quiet
```

## Acceptance Criteria

- Multi-chunk IPC streams append raw record-batch messages directly into `ShmArrowStreamWriter` when schemas match without re-parsing via `StreamReader`.
- `DatabricksArrowShmStream` streams decompressed `LZ4_FRAME` chunks directly into one valid unregistered `VTBARROW` region.
- Zero-row results keep the column schema, and `arrow_ipc::` tests pass with no leaked regions.

## Notes & Discoveries

None yet.

[^bigquery-arrow]: `src/rs/vertebra-bigquery/src/arrow_ipc.rs` — Reference SHM writer helper.
[^db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs` — Shared `VTBARROW` framing and writer.
[^db-py-broker]: `src/rs/vertebra-db/src/py_broker.rs` — SHM name generator.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — SHM ownership rules.
