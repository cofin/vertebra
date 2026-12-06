---
type: Task
id: "ch03-db2:t06"
chapter_id: ch03-db2
title: "Implement streaming Arrow IPC ShmRegion export"
description: "Stream borrowed rows from an async Db2RowStream directly into reusable Arrow ArrayBuilders and VTBARROW shared memory without row copies or multi-region pre-allocation."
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
  - "src/rs/vertebra-db/src/py_broker.rs:13-24"
files:
  - src/rs/vertebra-db2/src/arrow_export.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 290
plan_revision: 4
plan_commit: a75234db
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-arrow
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "Reference VTBARROW SHM Arrow IPC materializer"
  - id: cleanup-utils
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t11-db-small-utility-dedupe.md
    title: "Direct vertebra_db::py_broker::next_shm_name reuse rule"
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

Implement `src/rs/vertebra-db2/src/arrow_export.rs` and add `pub mod arrow_export;` to `src/lib.rs`. Feed borrowed rows from an async `Db2RowStream` directly into reusable columnar Arrow `ArrayBuilder`s (zero per-row `Vec<Db2CellValue>` allocations) and write bounded `RecordBatch` chunks through `ShmArrowStreamWriter` [^mssql-arrow] [^adr-004]. Upstream row reads are async (`Db2RowReader::next_ref`) [^crate-justybase-db2], so the trait and export functions are async; nothing calls `block_on`. Never pre-allocate `Vec<ShmArrowBatchPart>` simultaneous `/dev/shm` mappings.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:1-90`
- `src/rs/vertebra-db/src/lib.rs:55-70`
- `src/rs/vertebra-db/src/py_broker.rs:13-24` (`next_shm_name` called directly with `DB2_SHM_PREFIX`, no crate wrapper) [^cleanup-utils]

## Symbol & Signature Contracts

```rust
pub const DB2_SHM_PREFIX: &str = "/vtb-db2";
pub const DEFAULT_DB2_ARROW_SHM_CAPACITY: usize = 64 * 1024;
pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);

pub enum Db2ColumnBuilder {
    Boolean(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Binary(BinaryBuilder),
    Date32(Date32Builder),
    TimestampMicros(TimestampMicrosecondBuilder),
    Utf8(StringBuilder),
}

pub trait Db2RowStream: Send {
    fn columns(&self) -> &[Db2ColumnMeta];
    fn next_into_builders(
        &mut self,
        builders: &mut [Db2ColumnBuilder],
    ) -> impl Future<Output = Result<bool, Db2Error>> + Send;
}

pub fn sql_type_to_arrow(sql_type: Db2SqlType) -> DataType;
pub fn build_arrow_schema(columns: &[Db2ColumnMeta]) -> Arc<Schema>;
pub fn new_column_builders(columns: &[Db2ColumnMeta], capacity: usize) -> Vec<Db2ColumnBuilder>;
pub fn append_upstream_value(
    builder: &mut Db2ColumnBuilder,
    column: &Db2ColumnMeta,
    value: &justybase_db2::Db2ValueRef<'_>,
) -> Result<(), Db2Error>;
pub fn finish_record_batch(
    schema: &Arc<Schema>,
    builders: &mut [Db2ColumnBuilder],
) -> Result<RecordBatch, Db2Error>;
pub async fn stream_to_shm_region<S: Db2RowStream>(
    stream: &mut S,
    chunk_rows: usize,
) -> Result<ShmArrowBatchPart, Db2Error>;
pub async fn next_shm_batch<S: Db2RowStream>(
    stream: &mut S,
    schema: &Arc<Schema>,
    builders: &mut [Db2ColumnBuilder],
    chunk_rows: usize,
    emitted_any: &mut bool,
) -> Result<Option<ShmArrowBatchPart>, Db2Error>;
```

- The trait uses return-position `impl Future + Send` instead of `async fn`, avoiding the `async_fn_in_trait` lint and keeping futures spawnable. Callers use generics, not `dyn`.
- Arrow mapping: `Boolean` Boolean; `SmallInt` Int16; `Integer` Int32; `BigInt` Int64; `Real` Float32; `Double` Float64; `Binary`/`VarBinary`/`Blob` Binary; `Date` Date32; `Timestamp` `Timestamp(Microsecond, None)`; all others Utf8 (Decimal and DecFloat keep full precision as text, matching `vertebra-mssql`).
- `append_upstream_value` writes borrowed `Db2ValueRef<'_>` values straight into the matching `Db2ColumnBuilder`: narrows `Integer(i64)` into `Int16`/`Int32` (returning `Db2Error::data` on overflow), parses temporal `Text` via `codecs` helpers, appends `Text`/`Decimal`/`Bytes` slices directly, and rejects `Lob` / `ProgressiveLobReference` with `Db2Error::not_supported`.
- `finish_record_batch` calls `.finish()` on each builder (which resets builder state for reuse in the next chunk without reallocating the `Vec<Db2ColumnBuilder>`).
- `stream_to_shm_region` allocates one `ShmArrowStreamWriter` via `vertebra_db::py_broker::next_shm_name(DB2_SHM_PREFIX, '-')`, appends at most `chunk_rows.max(1)` rows per `RecordBatch` into that single region, and finishes the IPC stream.
- `next_shm_batch` pulls at most `chunk_rows.max(1)` rows into the caller's reusable `builders` and writes one bounded `ShmArrowStreamWriter` region, returning `Ok(Some(part))` per chunk and `Ok(None)` after EOF. Callers (`t13`) drive it lazily one chunk at a time so at most one `/dev/shm` segment exists per yielded batch.

## Edge Cases & Error Semantics

- Zero rows: `stream_to_shm_region` and `next_shm_batch` (when `!*emitted_any`) emit a valid IPC stream holding the full DRDA-derived schema and `0` rows.
- Mid-stream error: drop the `ShmArrowStreamWriter` so `ShmRegion` unlinks its segment immediately, then return the error.
- Row width mismatch returns `Db2Error::data`.
- `Lob` cells return `Db2Error::not_supported` (LOB columns stream through `stream_lob`).

## Public-Seam Test Blueprint

`#[tokio::test]` cases over an in-memory borrowed row stream:
- `test_sql_type_to_arrow_matrix`.
- `test_zero_row_stream_preserves_explicit_schema` (reads back with `StreamReader`).
- `test_stream_exceeding_32_mib_writes_single_shm_region` (`36 MiB` of text across small chunks into one `ShmArrowStreamWriter`).
- `test_next_shm_batch_lazy_chunking` (10 rows, `chunk_rows = 4` -> yields 4, 4, 2, then `None`, dropping each region before requesting the next).
- `test_mid_stream_error_unlinks_segment`.
- `test_row_width_mismatch_returns_data_error`.
- `test_int64_narrowing_overflow_returns_data_error`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib arrow_export:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Export is async end to end, feeds borrowed `Db2ValueRef<'_>` directly into reusable columnar `ArrayBuilder`s without `Vec<Db2CellValue>` row allocations, and never pre-allocates `Vec<ShmArrowBatchPart>`.
- Zero-row results keep the DRDA-derived schema.
- Segment names come from `vertebra_db::py_broker::next_shm_name(DB2_SHM_PREFIX, '-')` and unlink on drop or error.

## Notes & Discoveries

- Calling `next_shm_batch` lazily from a bounded producer (`t13`) keeps `/dev/shm` usage proportional to a single chunk rather than the full query result set.

[^mssql-arrow]: `src/rs/vertebra-mssql/src/arrow_export.rs` — Reference VTBARROW SHM Arrow IPC materializer.
[^cleanup-utils]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t11-db-small-utility-dedupe.md` — Direct `vertebra_db::py_broker::next_shm_name` reuse rule.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Producer-owned ShmCapsule ownership contract.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
