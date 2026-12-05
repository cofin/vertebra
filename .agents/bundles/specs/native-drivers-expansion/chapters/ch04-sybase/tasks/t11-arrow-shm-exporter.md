---
type: Task
id: "ch04-sybase:t11"
chapter_id: ch04-sybase
title: "Implement VTBARROW Arrow IPC exporter with zero-row schemas"
description: "Create arrow_export.rs mapping SAP ASE column metadata and decoded rows into Arrow RecordBatch and VTBARROW ShmRegion buffers while preserving zero-row schemas."
worksheet_format: compact
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch04-sybase:t06"
read_set:
  - "src/rs/vertebra-mssql/src/arrow_export.rs:1-120"
  - "src/rs/vertebra-sybase/src/codecs/mod.rs:1-90"
files:
  - src/rs/vertebra-sybase/src/arrow_export.rs
tests:
  - src/rs/vertebra-sybase/src/arrow_export.rs
estimated_loc: 230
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
  - id: mssql-arrow-export
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "Reference VTBARROW SHM region writer and SHM naming helper"
tags:
  - sybase
  - rust
  - arrow
  - shm
---

# Implement `VTBARROW` Arrow IPC exporter with zero-row schemas

## Objective & Scope Boundary

Implement `src/rs/vertebra-sybase/src/arrow_export.rs` converting `SybaseColumnMeta` and decoded rows into Arrow `RecordBatch` frames serialized into `VTBARROW` unregistered `ShmRegion` buffers. Preserve explicit Arrow schemas even when zero rows return. Include inline `#[cfg(test)] mod tests`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:1-120`
- `src/rs/vertebra-sybase/src/codecs/mod.rs:1-90`

## Contracts & Edge Cases

- Constant: `DEFAULT_SYBASE_ARROW_SHM_CAPACITY: usize = 64 * 1024`.
- `pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);`
- `pub fn next_sybase_shm_name() -> String` calls `vertebra_db::py_broker::next_shm_name("/vtb-sy", '-')`.
- `pub fn column_to_arrow_data_type(col: &SybaseColumnMeta) -> DataType`:
  - `Bit` -> `DataType::Boolean`
  - `Int1` -> `DataType::UInt8`, `SInt1` -> `DataType::Int8`, `Int2` -> `DataType::Int16`, `Int4` -> `DataType::Int32`, `Int8` | `IntN` -> `DataType::Int64` (narrow `IntN` to `Int64` so all nullable lengths fit without overflow)
  - `UInt2` -> `DataType::UInt16`, `UInt4` -> `DataType::UInt32`, `UInt8` | `UIntN` -> `DataType::UInt64`
  - `Flt4` -> `DataType::Float32`, `Flt8` | `FltN` -> `DataType::Float64`
  - `NumericN` | `DecimalN` -> `DataType::Decimal128(col.precision.clamp(1, 38), col.scale.min(col.precision.clamp(1, 38)) as i8)`
  - `Money` | `MoneyN` -> `DataType::Decimal128(19, 4)`, `Money4` -> `DataType::Decimal128(10, 4)`
  - `Date` | `DateN` -> `DataType::Date32`
  - `Time` | `TimeN` | `BigTime` -> `DataType::Time64(TimeUnit::Microsecond)`
  - `DateTime` | `DateTime4` | `DateTimeN` | `BigDateTime` -> `DataType::Timestamp(TimeUnit::Microsecond, None)`
  - `LongBinary` when `col.is_unicode_binary()` (`unichar`/`univarchar`) -> `DataType::Utf8`
  - `Binary` | `VarBinary` | `LongBinary` | `Image` -> `DataType::Binary`
  - `Char` | `VarChar` | `LongChar` | `Text` | `UniText` | `Null` -> `DataType::Utf8`
- `pub fn build_arrow_schema(columns: &[SybaseColumnMeta]) -> Arc<Schema>` uses non-empty `col.label` (falling back to `col.name`, or `format!("col_{idx}")` if both empty) and preserves `col.nullable`.
- `pub fn rows_to_record_batch(schema: &Arc<Schema>, columns: &[SybaseColumnMeta], rows: &[Vec<SybaseCellValue>]) -> Result<RecordBatch, SybaseError>`:
  - When `rows.is_empty()`, return `RecordBatch::new_empty(Arc::clone(schema))`.
  - When `columns.is_empty()`, return `RecordBatch::new_empty(Arc::new(Schema::empty()))`.
  - Use `Decimal128Array::from_iter(...).with_precision_and_scale(p, s)` for exact decimals and money values.
  - Compute `Date32` as `date.num_days_from_ce() - 719_163` (Unix epoch).
  - Compute `Time64(Microsecond)` as `i64::from(time.num_seconds_from_midnight()) * 1_000_000 + i64::from(time.nanosecond() / 1_000)`.
  - Compute `Timestamp(Microsecond, None)` via `dt.and_utc().timestamp_micros()`.
- `pub fn write_record_batch_to_shm(batch: &RecordBatch) -> Result<ShmArrowBatchPart, SybaseError>` encodes an Arrow IPC stream with `StreamWriter` and writes it via `write_shm_arrow_region_unregistered`.
- `pub fn chunk_rows_to_shm(columns: &[SybaseColumnMeta], rows: &[Vec<SybaseCellValue>], batch_size: usize) -> Result<Vec<ShmArrowBatchPart>, SybaseError>`:
  - Always emits at least one `ShmArrowBatchPart` carrying the explicit schema when `rows.is_empty()` and `!columns.is_empty()`.
  - Rejects `batch_size == 0` with `SybaseError::config`.

## Test Matrix

| Case | Input | Expected Output / Error |
| --- | --- | --- |
| Zero-row schema preservation | 3 typed columns (`Int4`, `NumericN(12,2)`, `UniChar`), `rows = []` | Valid IPC stream decoded with `StreamReader`, `0` rows, exact 3 Arrow fields |
| Exact `Decimal128` money | `Money` `-123.4500` | `Decimal128(19, 4)` with value `-1_234_500` |
| Temporal values | `Date`, `BigTime`, `BigDateTime` | `Date32`, `Time64(us)`, `Timestamp(us, None)` round-trip |
| Chunked export | `5` rows, `batch_size = 2` | `3` SHM batch parts with counts `2`, `2`, `1` |
| Invalid `batch_size` | `batch_size = 0` | `Err(InterfaceError)` |
| SHM prefix format | `next_sybase_shm_name()` | Starts with `"/vtb-sy-"` |

## Verification

Check Rust 2024 formatting. Compiled Arrow SHM tests run in `t15`.

```bash
rustfmt --edition 2024 --check src/rs/vertebra-sybase/src/arrow_export.rs
```

## Acceptance Criteria

- [ ] Zero-row results emit a valid `VTBARROW` IPC stream with exact column names, nullability, and Arrow types.
- [ ] `numeric`/`decimal` and `money`/`smallmoney` use exact `Decimal128` without floating-point rounding.
- [ ] `unichar` and `univarchar` map to `Utf8`; `image` and `varbinary` map to `Binary`.
- [ ] Inline `#[cfg(test)] mod tests` covers all six matrix rows.
