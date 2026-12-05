---
type: Task
id: "ch03-db2:t05"
chapter_id: ch03-db2
title: "Implement streaming Arrow IPC ShmRegion export"
description: "Stream Db2RowReader rows into chunked Arrow RecordBatches and VTBARROW POSIX shared memory, bypassing the 32 MiB cap."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t04"
read_set:
  - "src/rs/vertebra-mssql/src/arrow_export.rs:1-90"
  - "src/rs/vertebra-db/src/lib.rs:55-70"
files:
  - src/rs/vertebra-db2/src/arrow_export.rs
tests: []
estimated_loc: 240
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-05T19:45:00Z"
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
    title: "Upstream 32 MiB materialized cap note"
tags:
  - db2
  - rust
  - arrow
  - shm
---

# Implement streaming Arrow IPC `ShmRegion` export

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/arrow_export.rs` to convert a streaming row iterator (`Db2RowStream`) into Arrow `RecordBatch` chunks written into `VTBARROW` POSIX shared memory via `ShmArrowStreamWriter` [^mssql-arrow] [^adr-004]. Streaming row-by-row avoids buffering full result sets in memory and bypasses the upstream `justybase-db2` `32 MiB` materialized result cap [^crate-justybase-db2]. Include inline `#[cfg(test)] mod tests`, including a synthetic stream exceeding `32 MiB` logical payload.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:1-90`
- `src/rs/vertebra-db/src/lib.rs:55-70`

## Symbol & Signature Contracts

```rust
pub const DEFAULT_DB2_ARROW_SHM_CAPACITY: usize = 64 * 1024;
pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);

pub trait Db2RowStream {
    fn columns(&self) -> &[Db2ColumnMeta];
    fn next_row(&mut self) -> Result<Option<Vec<Db2CellValue>>, Db2Error>;
}

#[inline]
pub fn next_db2_shm_name() -> String {
    next_shm_name("/vtb-db2", '-')
}

pub fn sql_type_to_arrow(sql_type: Db2SqlType) -> DataType;
pub fn build_arrow_schema(columns: &[Db2ColumnMeta]) -> Arc<Schema>;
pub fn build_record_batch(
    schema: &Arc<Schema>,
    columns: &[Db2ColumnMeta],
    rows: &[Vec<Db2CellValue>],
) -> Result<RecordBatch, Db2Error>;
pub fn stream_to_shm_region(
    stream: &mut dyn Db2RowStream,
    chunk_rows: usize,
) -> Result<ShmArrowBatchPart, Db2Error>;
pub fn stream_to_shm_batches(
    stream: &mut dyn Db2RowStream,
    chunk_rows: usize,
) -> Result<Vec<ShmArrowBatchPart>, Db2Error>;
```

- `sql_type_to_arrow` mapping:
  - `Boolean` -> `DataType::Boolean`
  - `SmallInt` -> `DataType::Int16`
  - `Integer` -> `DataType::Int32`
  - `BigInt` -> `DataType::Int64`
  - `Real` -> `DataType::Float32`
  - `Double` -> `DataType::Float64`
  - `Decimal` / `DecFloat` / `Char` / `VarChar` / `Graphic` / `VarGraphic` / `Clob` / `DbClob` / `Xml` / `Time` / `Unknown(_)` -> `DataType::Utf8`
  - `Binary` / `VarBinary` / `Blob` -> `DataType::Binary`
  - `Date` -> `DataType::Date32`
  - `Timestamp { .. }` -> `DataType::Timestamp(TimeUnit::Microsecond, None)`
- `stream_to_shm_region` pulls at most `chunk_rows.max(1)` rows per `RecordBatch`, writes each batch incrementally to `arrow_ipc::writer::StreamWriter` backed by `ShmArrowStreamWriter`, clears the row buffer, and finishes the stream cleanly.
- `stream_to_shm_batches` produces one `ShmArrowBatchPart` per `chunk_rows` batch so `stream_arrow_batches()` never materializes the entire result in a single `RecordBatch`.

## Edge Cases & Error Semantics

- **Zero-row result:** When `next_row()` returns `Ok(None)` immediately, write a valid Arrow IPC stream containing the schema from `build_arrow_schema(stream.columns())` and zero rows (`row_count = 0`).
- **Mid-stream error:** If `next_row()` fails after several chunks, drop the writer and let `ShmRegion` release and unlink its POSIX SHM segment without leaking files in `/dev/shm`.
- **Large logical stream (`> 32 MiB`):** Chunk buffer holds at most `chunk_rows` rows at once so memory stays bounded while writing a stream exceeding `32 MiB`.
- **Column length mismatch:** If a row has fewer or more cells than `columns.len()`, return `Db2Error::data` instead of panicking on index access.
- **Temporal precision:** Convert `NaiveDate` to days since `1970-01-01` and `NaiveDateTime` to Unix microseconds; return `Db2Error::data` on timestamp overflow.

## Public-Seam Test Blueprint

Add inline `#[cfg(test)] mod tests`:
- `test_sql_type_to_arrow_matrix`: asserts all `Db2SqlType` variants map cleanly.
- `test_zero_row_stream_preserves_explicit_schema`: reads back the IPC stream via `arrow_ipc::reader::StreamReader` and checks field names, types, and `0` rows.
- `test_stream_to_shm_region_exceeds_32_mib`: feeds a synthetic `Db2RowStream` yielding `36 MiB` of UTF-8 payload across small chunks, verifies total bytes and row count, and confirms segment cleanup on drop.
- `test_stream_to_shm_batches_chunking`: verifies 10 rows with `chunk_rows = 4` yields 3 SHM parts (`4`, `4`, `2` rows).
- `test_mid_stream_error_cleans_up_shm`: simulates an error on row 5 and verifies no error swallow or panic.
- `test_row_width_mismatch_returns_data_error`.

## Verification

Run targeted Rust tests once `t13` wires `src/lib.rs`:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 arrow_export::tests --quiet
```

## Acceptance Criteria

- Streaming export handles `> 32 MiB` logical row streams without full-result row buffering.
- Zero-row results retain exact Arrow schema metadata from DRDA columns.
- POSIX SHM names follow `/vtb-db2-<pid>-<seq>` and clean up on drop or mid-stream error.

## Notes & Discoveries

- Keeping `Decimal` as `DataType::Utf8` mirrors `vertebra-mssql` (`arrow_export.rs:63-73`) and preserves Db2 `DECIMAL(31, s)` and `DECFLOAT(34)` precision without `Decimal128` overflow.

[^mssql-arrow]: `src/rs/vertebra-mssql/src/arrow_export.rs` — Reference `VTBARROW` SHM Arrow IPC writer.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Shared-memory capsule ownership invariant.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
