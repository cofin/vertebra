---
type: Task
id: "ch04-sybase:t22"
chapter_id: ch04-sybase
title: "Implement the VTBARROW Arrow exporter with zero-row schemas"
description: "Create arrow_export.rs streaming Sybase column metadata and decoded rows into Arrow RecordBatch frames via ShmArrowStreamWriter with zero-row schema preservation."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t11"
  - "ch04-sybase:t21"
read_set:
  - "src/rs/vertebra-mssql/src/arrow_export.rs:1-120"
  - "src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter"
  - "src/rs/vertebra-db/src/arrow_ffi.rs"
  - "src/rs/vertebra-db/src/py_broker.rs:17-25"
files:
  - src/rs/vertebra-sybase/src/arrow_export.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/arrow_export.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: mssql-arrow-export
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "Reference VTBARROW SHM region writer"
  - id: db-arrow-shm
    resource: src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter
    title: "Incremental VTBARROW shared-memory stream writer"
  - id: db-py-broker
    resource: src/rs/vertebra-db/src/py_broker.rs
    title: "BrokerPoolRegistry and next_shm_name helpers"
tags:
  - sybase
  - rust
  - arrow
  - shm
---

# Implement the VTBARROW Arrow exporter with zero-row schemas

## Objective & Scope Boundary

Stream decoded rows incrementally into `VTBARROW` POSIX shared memory via `ShmArrowStreamWriter` and preserve explicit schemas for zero-row results without buffering full `SybaseQueryResult` vectors or pre-allocating `Vec<ShmArrowBatchPart>`. Add `mod arrow_export;` to `lib.rs`. [^mssql-arrow-export] [^db-arrow-shm] [^db-py-broker]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:1-120`
- `src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter`
- `src/rs/vertebra-db/src/arrow_ffi.rs`
- `src/rs/vertebra-db/src/py_broker.rs:17-25`

## Contracts & Edge Cases

- `DEFAULT_SYBASE_ARROW_SHM_CAPACITY = 64 * 1024`; `SYBASE_SHM_PREFIX = "/vtb-sy"`; `pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>)`. Call `vertebra_db::py_broker::next_shm_name(SYBASE_SHM_PREFIX, '-')` directly instead of duplicating a crate-local name formatter.
- `pub fn column_to_arrow_data_type(col) -> DataType`: `Bit` Boolean; `Int1` UInt8; `SInt1` Int8; `Int2` Int16; `Int4` Int32; `Int8`/`IntN` Int64; `UInt2` UInt16; `UInt4` UInt32; `UInt8`/`UIntN` UInt64; `Flt4` Float32; `Flt8`/`FltN` Float64; `NumericN`/`DecimalN` `Decimal128(p, s)`; `Money`/`MoneyN` `Decimal128(19, 4)`; `Money4` `Decimal128(10, 4)`; `Date`/`DateN` Date32; `Time`/`TimeN`/`BigTimeN` `Time64(Microsecond)`; `DateTime`/`DateTime4`/`DateTimeN`/`BigDateTimeN` `Timestamp(Microsecond, None)`; unicode `LongBinary` and `Image` with usertype `36` Utf8; other binary types Binary; character types and `Null` Utf8.
- `pub fn build_arrow_schema(columns) -> Arc<Schema>` uses the label, then the name, then `col_<idx>`, and keeps nullability.
- `pub fn rows_to_record_batch(schema, columns, rows) -> Result<RecordBatch, SybaseError>` returns `RecordBatch::new_empty(schema)` for zero rows and builds `Decimal128Array` with precision and scale.
- `pub fn open_sybase_shm_writer(schema: &Schema) -> Result<ShmArrowStreamWriter, SybaseError>` encodes the Arrow IPC schema header frame and creates a `ShmArrowStreamWriter::create(&next_shm_name(SYBASE_SHM_PREFIX, '-'), DEFAULT_SYBASE_ARROW_SHM_CAPACITY, &schema_frame)`.
- `pub struct SybaseArrowStreamExporter` wraps a `ShmArrowStreamWriter`, `Arc<Schema>`, `Vec<SybaseColumnMeta>`, bounded row buffer (capacity `batch_size`), and total row counter:
  - `new(columns, batch_size)` rejects `batch_size == 0` with `SybaseError::config` and opens the `ShmArrowStreamWriter` with the schema frame immediately.
  - `push_row(row: Vec<SybaseCellValue>) -> Result<(), SybaseError>` appends directly from `decode_row` and flushes one IPC `RecordBatch` frame into `ShmArrowStreamWriter` whenever the bounded buffer reaches `batch_size`, clearing the buffer so memory stays `O(batch_size)` rather than buffering the full result or a `Vec<ShmArrowBatchPart>`.
  - `finish(self) -> Result<ShmArrowBatchPart, SybaseError>` flushes remaining rows (or writes a schema-carrying zero-row stream when zero rows arrived), finalizes the `VTBARROW` EOS marker, and returns `(shm_name, byte_len, row_count, region)`.
- Reuse `vertebra_db::arrow_ffi` for any Arrow IPC/FFI decode or schema bridging rather than duplicating IPC helpers.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Zero-row schema | 3 typed columns, no rows pushed | `ShmArrowStreamWriter` stream with 3 fields and 0 rows |
| Money | `-123.4500` | `Decimal128(19, 4)` value `-1_234_500` |
| Temporal | `Date`, `BigTimeN`, `BigDateTimeN` | `Date32`, `Time64(us)`, `Timestamp(us)` |
| Streaming batches | 5 rows pushed, `batch_size = 2` | Single `ShmArrowStreamWriter` segment holding batches of 2, 2, 1 rows with bounded buffer |
| Zero batch size | `batch_size = 0` | `Err(Interface)` |
| SHM name | `next_shm_name(SYBASE_SHM_PREFIX, '-')` | Starts with `/vtb-sy-` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib arrow_export:: --quiet
```

## Acceptance Criteria

- [ ] Streaming export feeds rows directly into `ShmArrowStreamWriter` in bounded `batch_size` chunks without buffering a full `SybaseQueryResult` or pre-allocating `Vec<ShmArrowBatchPart>`.
- [ ] Zero-row results produce a valid IPC stream with exact names, nullability, and types.
- [ ] `cargo test --lib arrow_export::` passes with all six matrix rows.

[^mssql-arrow-export]: `src/rs/vertebra-mssql/src/arrow_export.rs` — Reference VTBARROW SHM region writer.
[^db-arrow-shm]: `src/rs/vertebra-db/src/arrow_shm.rs::ShmArrowStreamWriter` — Incremental VTBARROW shared-memory stream writer.
[^db-py-broker]: `src/rs/vertebra-db/src/py_broker.rs` — BrokerPoolRegistry and next_shm_name helpers.
