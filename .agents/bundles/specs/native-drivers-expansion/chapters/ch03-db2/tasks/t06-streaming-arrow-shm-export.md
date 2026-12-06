---
type: Task
id: "ch03-db2:t06"
chapter_id: ch03-db2
title: "Implement streaming Arrow IPC ShmRegion export"
description: "Stream rows from an async Db2RowStream into chunked Arrow RecordBatches in VTBARROW shared memory with explicit zero-row schemas."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t04"
  - "ch03-db2:t05"
read_set:
  - "src/rs/vertebra-mssql/src/arrow_export.rs:1-90"
  - "src/rs/vertebra-db/src/lib.rs:55-70"
files:
  - src/rs/vertebra-db2/src/arrow_export.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 280
plan_revision: 3
plan_commit: ca4b96e4
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T23:30:00Z"
commit: null
sources:
  - id: mssql-arrow
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "Reference VTBARROW SHM Arrow IPC materializer"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Producer-owned ShmCapsule ownership contract"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - arrow
  - shm
---

# Implement streaming Arrow IPC `ShmRegion` export

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/arrow_export.rs` and add `pub mod arrow_export;` to `src/lib.rs`. Pull rows from an async `Db2RowStream` and write bounded `RecordBatch` chunks through `ShmArrowStreamWriter` [^mssql-arrow] [^adr-004]. Upstream row reads are async (`Db2RowReader::next` and `next_ref`) [^crate-justybase-db2], so the trait and the export functions are async; nothing calls `block_on`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:1-90`
- `src/rs/vertebra-db/src/lib.rs:55-70`

## Symbol & Signature Contracts

```rust
pub const DEFAULT_DB2_ARROW_SHM_CAPACITY: usize = 64 * 1024;
pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);

pub trait Db2RowStream: Send {
    fn columns(&self) -> &[Db2ColumnMeta];
    fn next_row(&mut self) -> impl Future<Output = Result<Option<Vec<Db2CellValue>>, Db2Error>> + Send;
}

pub fn next_db2_shm_name() -> String; // next_shm_name("/vtb-db2", '-')
pub fn sql_type_to_arrow(sql_type: Db2SqlType) -> DataType;
pub fn build_arrow_schema(columns: &[Db2ColumnMeta]) -> Arc<Schema>;
pub fn build_record_batch(schema: &Arc<Schema>, columns: &[Db2ColumnMeta], rows: &[Vec<Db2CellValue>]) -> Result<RecordBatch, Db2Error>;
pub async fn stream_to_shm_region<S: Db2RowStream>(stream: &mut S, chunk_rows: usize) -> Result<ShmArrowBatchPart, Db2Error>;
pub async fn stream_to_shm_batches<S: Db2RowStream>(stream: &mut S, chunk_rows: usize) -> Result<Vec<ShmArrowBatchPart>, Db2Error>;
```

- The trait uses a return-position `impl Future + Send` instead of `async fn`, which avoids the `async_fn_in_trait` lint and keeps futures spawnable. Callers use generics, not `dyn`.
- Arrow mapping: `Boolean` Boolean; `SmallInt` Int16; `Integer` Int32; `BigInt` Int64; `Real` Float32; `Double` Float64; `Binary`/`VarBinary`/`Blob` Binary; `Date` Date32; `Timestamp` `Timestamp(Microsecond, None)`; all others Utf8 (Decimal and DecFloat keep full precision as text, matching `vertebra-mssql`).
- `build_record_batch` narrows `Int64` cells into Int16/Int32 builders by column type and returns `Db2Error::data` on overflow.
- `stream_to_shm_region` buffers at most `chunk_rows.max(1)` rows, writes each batch, clears the buffer, and finishes the IPC stream.
- `stream_to_shm_batches` emits one part per chunk.

## Edge Cases & Error Semantics

- Zero rows: write a valid IPC stream holding the full schema and `0` rows.
- Mid-stream error: drop the writer so `ShmRegion` unlinks its segment, then return the error.
- Row width mismatch returns `Db2Error::data`.
- `Lob` cells return `Db2Error::not_supported` (LOB columns stream through `stream_lob`).

## Public-Seam Test Blueprint

`#[tokio::test]` cases over an in-memory `VecRowStream`:
- `test_sql_type_to_arrow_matrix`.
- `test_zero_row_stream_preserves_explicit_schema` (reads back with `StreamReader`).
- `test_stream_exceeding_32_mib_keeps_bounded_buffer` (`36 MiB` of text across small chunks).
- `test_stream_to_shm_batches_chunking` (10 rows, `chunk_rows = 4` -> 4, 4, 2).
- `test_mid_stream_error_unlinks_segment`.
- `test_row_width_mismatch_returns_data_error`.
- `test_int64_narrowing_overflow_returns_data_error`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib arrow_export:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Export is async end to end and holds at most one chunk of rows.
- Zero-row results keep the DRDA-derived schema.
- Segment names follow `/vtb-db2-<pid>-<seq>` and unlink on drop or error.

[^mssql-arrow]: `src/rs/vertebra-mssql/src/arrow_export.rs` — Reference VTBARROW SHM Arrow IPC materializer.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Producer-owned ShmCapsule ownership contract.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
