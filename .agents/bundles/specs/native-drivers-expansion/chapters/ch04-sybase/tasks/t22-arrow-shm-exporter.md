---
type: Task
id: "ch04-sybase:t22"
chapter_id: ch04-sybase
title: "Implement the VTBARROW Arrow exporter with zero-row schemas"
description: "Create arrow_export.rs mapping Sybase column metadata and rows to Arrow RecordBatch values written into VTBARROW ShmRegion buffers."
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
  - "src/rs/vertebra-db/src/py_broker.rs:17-25"
files:
  - src/rs/vertebra-sybase/src/arrow_export.rs
  - src/rs/vertebra-sybase/src/lib.rs
tests:
  - src/rs/vertebra-sybase/src/arrow_export.rs
estimated_loc: 300
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T22:30:00Z"
commit: null
sources:
  - id: mssql-arrow-export
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "Reference VTBARROW SHM region writer"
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

Convert decoded results to Arrow IPC in shared memory and keep explicit schemas for zero-row results. Add `mod arrow_export;` to `lib.rs`. [^mssql-arrow-export] [^db-py-broker]

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:1-120`
- `src/rs/vertebra-db/src/py_broker.rs:17-25`

## Contracts & Edge Cases

- `DEFAULT_SYBASE_ARROW_SHM_CAPACITY = 64 * 1024`; `pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>)`.
- `pub fn next_sybase_shm_name() -> String` calls `vertebra_db::py_broker::next_shm_name("/vtb-sy", '-')`.
- `pub fn column_to_arrow_data_type(col) -> DataType`: `Bit` Boolean; `Int1` UInt8; `SInt1` Int8; `Int2` Int16; `Int4` Int32; `Int8`/`IntN` Int64; `UInt2` UInt16; `UInt4` UInt32; `UInt8`/`UIntN` UInt64; `Flt4` Float32; `Flt8`/`FltN` Float64; `NumericN`/`DecimalN` `Decimal128(p, s)`; `Money`/`MoneyN` `Decimal128(19, 4)`; `Money4` `Decimal128(10, 4)`; `Date`/`DateN` Date32; `Time`/`TimeN`/`BigTimeN` `Time64(Microsecond)`; `DateTime`/`DateTime4`/`DateTimeN`/`BigDateTimeN` `Timestamp(Microsecond, None)`; unicode `LongBinary` and `Image` with usertype `36` Utf8; other binary types Binary; character types and `Null` Utf8.
- `pub fn build_arrow_schema(columns) -> Arc<Schema>` uses the label, then the name, then `col_<idx>`, and keeps nullability.
- `pub fn rows_to_record_batch(schema, columns, rows) -> Result<RecordBatch, SybaseError>` returns `RecordBatch::new_empty(schema)` for zero rows and builds `Decimal128Array` with precision and scale.
- `pub fn write_record_batch_to_shm(batch) -> Result<ShmArrowBatchPart, SybaseError>` uses `StreamWriter` and `write_shm_arrow_region_unregistered`.
- `pub fn chunk_rows_to_shm(columns, rows, batch_size) -> Result<Vec<ShmArrowBatchPart>, SybaseError>` emits at least one schema-carrying part for zero rows and rejects `batch_size == 0` with `SybaseError::config`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Zero-row schema | 3 typed columns, no rows | IPC stream with 3 fields and 0 rows |
| Money | `-123.4500` | `Decimal128(19, 4)` value `-1_234_500` |
| Temporal | `Date`, `BigTimeN`, `BigDateTimeN` | `Date32`, `Time64(us)`, `Timestamp(us)` |
| Chunking | 5 rows, size 2 | Parts of 2, 2, 1 rows |
| Zero batch size | `batch_size = 0` | `Err(Interface)` |
| SHM name | `next_sybase_shm_name()` | Starts with `/vtb-sy-` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sybase --lib arrow_export:: --quiet
```

## Acceptance Criteria

- [ ] Zero-row results produce a valid IPC stream with exact names, nullability, and types.
- [ ] `cargo test --lib arrow_export::` passes with all six matrix rows.

[^mssql-arrow-export]: `src/rs/vertebra-mssql/src/arrow_export.rs` — Reference VTBARROW SHM region writer.
[^db-py-broker]: `src/rs/vertebra-db/src/py_broker.rs` — BrokerPoolRegistry and next_shm_name helpers.
