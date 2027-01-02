---
type: Task
id: "ch11:t01"
chapter_id: ch11-mssql-typed-arrow-export
title: "Export MSSQL Decimaln, Timen, and Guid as typed Arrow arrays"
description: "Update vertebra-mssql arrow_export.rs and MssqlColumnMeta to materialize TDS Decimaln/Numericn as Decimal128(p, s), Timen as Time64(Nanosecond), and Guid as FixedSizeBinary(16) with arrow.uuid metadata."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on: []
read_set:
  - .agents/bundles/specs/vdp-stacked-prs/chapters/ch11-mssql-typed-arrow-export/spec.md
  - crates/vertebra-mssql/src/arrow_export.rs
  - crates/vertebra-mssql/src/codecs.rs
  - crates/vertebra-mssql/src/params.rs
  - crates/vertebra-mssql/src/cursor.rs
  - crates/vertebra-mssql/Cargo.toml
files:
  - crates/vertebra-mssql/src/codecs.rs
  - crates/vertebra-mssql/src/arrow_export.rs
  - crates/vertebra-mssql/src/cursor.rs
  - crates/vertebra-mssql/src/py_client.rs
tests:
  - crates/vertebra-mssql/src/arrow_export.rs
estimated_loc: 240
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T02:44:00Z"
commit: "dd33aaeda"
last_verified_commit: "dd33aaeda"
last_verified_at: "2027-01-02T03:25:35Z"
verification_evidence: "cargo test -p vertebra-mssql --lib (60/60), clippy --no-default-features & default (0 warnings)"
sources:
  - id: mssql-arrow
    resource: repo:crates/vertebra-mssql/src/arrow_export.rs::rows_to_record_batch
    title: "Current TDS-to-Arrow schema builder and batch materializer"
  - id: mssql-codecs
    resource: repo:crates/vertebra-mssql/src/codecs.rs::MssqlColumnMeta
    title: "MssqlColumnMeta and MssqlQueryResult::extract_columns"
  - id: mssql-params
    resource: repo:crates/vertebra-mssql/src/params.rs::parse_decimal_numeric
    title: "SQL Server 38-digit decimal precision bounds and Numeric helpers"
  - id: mssql-cursor
    resource: repo:crates/vertebra-mssql/src/cursor.rs
    title: "Unit test sites constructing MssqlColumnMeta literals"
tags:
  - mssql
  - arrow
  - decimal128
  - time64
  - uuid
---

# `ch11:t01` — Export MSSQL `Decimaln`, `Timen`, and `Guid` as Typed Arrow Arrays

## Objective & Scope Boundary

Replace the lossy `DataType::Utf8` mapping for TDS `ColumnType::Decimaln`, `ColumnType::Numericn`, `ColumnType::Timen`, and `ColumnType::Guid` in `crates/vertebra-mssql/src/arrow_export.rs` with native Arrow `Decimal128(p, s)`, `Time64(TimeUnit::Nanosecond)`, and `FixedSizeBinary(16)` (with canonical `ARROW:extension:name = "arrow.uuid"` metadata) [^mssql-arrow].

Scope is strictly limited to `MssqlColumnMeta` precision/scale metadata capture in `codecs.rs`, typed schema/array construction in `arrow_export.rs`, updating test literal call sites if `MssqlColumnMeta` fields expand, and unit tests in `arrow_export.rs`. Leave `bulk_load.rs`, wire loopback tests, Python tests, and OKF docs to `ch11:t02`.

## Bounded Read Manifest

- `crates/vertebra-mssql/src/arrow_export.rs` — `column_to_arrow_data_type`, `build_arrow_schema`, `rows_to_record_batch`, and unit tests [^mssql-arrow].
- `crates/vertebra-mssql/src/codecs.rs` — `MssqlColumnMeta`, `MssqlCellValue`, and `MssqlQueryResult::extract_columns` [^mssql-codecs].
- `crates/vertebra-mssql/src/params.rs` — `MAX_DECIMAL_DIGITS` (`38`) and `Numeric` scale bounds [^mssql-params].
- `crates/vertebra-mssql/src/cursor.rs` — existing test literals constructing `MssqlColumnMeta` [^mssql-cursor].

## Symbol & Signature Contracts

Refer to the owning chapter [spec.md](../spec.md) for the full TDS-to-Arrow mapping table. Implement these concrete contracts:

- **`MssqlColumnMeta` (`crates/vertebra-mssql/src/codecs.rs`)**:
  - Add `pub precision: Option<u8>` and `pub scale: Option<u8>` plus a convenience constructor `MssqlColumnMeta::new(name: impl Into<String>, column_type: ColumnType) -> Self` (setting both to `None`) and `with_decimal_meta(self, precision: u8, scale: u8) -> Self` [^mssql-codecs].
  - Inspect the post-`ch01` upgraded `tiberius::Column` API in `MssqlQueryResult::extract_columns`: populate `(precision, scale)` whenever `tiberius::Column` exposes declared decimal precision/scale for `Decimaln`/`Numericn`, and leave `(None, None)` when not exposed or for non-decimal types.
  - Update existing struct-literal initializers in `cursor.rs`, `py_client.rs`, and `arrow_export.rs` tests to set `precision: None, scale: None` or use `MssqlColumnMeta::new` [^mssql-cursor].
- **Schema & Field Builders (`crates/vertebra-mssql/src/arrow_export.rs`)**:
  - Keep `pub fn column_to_arrow_data_type(col_type: ColumnType, rows: &[Vec<MssqlCellValue>], col_idx: usize) -> DataType` updated to return `Decimal128(p, s)`, `Time64(TimeUnit::Nanosecond)`, and `FixedSizeBinary(16)` for `Decimaln`/`Numericn`, `Timen`, and `Guid` (and matching sample-inferred types for `Null`/`Udt`/`SSVariant`).
  - Add `pub fn column_to_arrow_field(col: &MssqlColumnMeta, rows: &[Vec<MssqlCellValue>], col_idx: usize) -> Field`:
    - Uses `col.precision` / `col.scale` for `Decimaln`/`Numericn` when present and valid (`1..=38`, `s <= p`), otherwise calls `infer_decimal_precision_scale(rows, col_idx)`.
    - Attaches `ARROW:extension:name = "arrow.uuid"` metadata on `Field` for `ColumnType::Guid` and for `Null`/`Udt`/`SSVariant` columns whose first non-null sample is `MssqlCellValue::Uuid(_)`.
  - Update `build_arrow_schema` to build each `Field` via `column_to_arrow_field` [^mssql-arrow].
- **Typed Array Materialization (`rows_to_record_batch`)**:
  - `DataType::Decimal128(precision, scale)`: rescale each `MssqlCellValue::Decimal(num)` via `rescale_numeric_to_i128(num, *precision, *scale) -> Result<i128, MssqlError>`, push `None` only for `None | Some(MssqlCellValue::Null)`, return `Err(MssqlError::data(...))` for any other non-null cell variant, and build `Decimal128Array::from(vals).with_precision_and_scale(*precision, *scale)` mapped to `MssqlError::data`.
  - `DataType::Time64(TimeUnit::Nanosecond)`: convert each `MssqlCellValue::Time(t)` via `naive_time_to_nanos(t)` (`i64::from(t.num_seconds_from_midnight()) * 1_000_000_000 + i64::from(t.nanosecond())`), push `None` only for `None | Some(MssqlCellValue::Null)`, return `Err(MssqlError::data(...))` for any other non-null cell variant, and build `Time64NanosecondArray::from(vals)`.
  - `DataType::FixedSizeBinary(16)`: emit 16-byte big-endian `u.as_bytes()` for `MssqlCellValue::Uuid(u)` and raw 16-byte slice for `MssqlCellValue::Bytes(b)` when `b.len() == 16`, push `None` only for `None | Some(MssqlCellValue::Null)`, return `Err(MssqlError::data(...))` for non-null `MssqlCellValue::Bytes(b)` with `b.len() != 16` or any other mismatched non-null cell variant, and build via `FixedSizeBinaryBuilder::with_capacity(num_rows, 16)`.

## Edge Cases & Error Semantics

- **Mixed per-row `Numeric` scales**: When `MssqlColumnMeta` lacks declared `(p, s)` and rows carry scales `2` and `4` (e.g., `12.34` and `0.0005`), infer `s = 4` and rescale `12.34` (`1234`, scale 2) -> `123400` (scale 4) with `checked_mul`.
- **Negative and zero decimals**: Preserve sign on `-0.0001`, `-999...999` (38 nines), and `0.00`; ensure `digit_count(0) == 1` so `precision >= max(1, scale)`.
- **Max precision/scale 38**: `Numeric::new_with_scale(i128, 38)` and `DECIMAL(38, 0)` (magnitude up to `10^38 - 1`) must succeed without overflowing `u128`/`i128` during digit counting or `10_i128.pow(delta)` (never compute `10_i128.pow(38)` directly when checking range; compare `abs_val` against `10_u128.pow(p)` only for `p < 38` and against `MAX_DECIMAL_MAGNITUDE_EXCLUSIVE` `10^38` for `p == 38`) [^mssql-params].
- **Overflow / precision loss**: If a declared `(p, s)` cannot represent a row value (e.g., `row_scale > s` with non-zero remainder `val % 10^delta != 0`, or rescaled magnitude exceeds `p` digits), return `Err(MssqlError::data(...))` instead of panicking or truncating.
- **Invalid non-null cell variants & bad UUID byte lengths**: In `Decimal128`, `Time64(Nanosecond)`, and `FixedSizeBinary(16)` columns, return `Err(MssqlError::data(...))` whenever a row carries non-null `MssqlCellValue::Bytes(b)` with `b.len() != 16` or any mismatched non-null `MssqlCellValue` variant rather than silently dropping the cell to `NULL`.
- **Empty and all-null decimal columns**: When `col.precision`/`col.scale` are `Some((p, s))`, emit `DataType::Decimal128(p, s)`; when absent and zero non-null `Decimal` rows exist, emit `DataType::Decimal128(38, 0)`.
- **Leap-second `NaiveTime`**: If `t.nanosecond() >= 1_000_000_000`, clamp the subsecond nanosecond component to `999_999_999` or guard against exceeding `86_400_000_000_000 - 1` so Arrow `Time64(Nanosecond)` stays within valid day range.
- **Pure-Rust feature gate**: Keep `codecs.rs` and `arrow_export.rs` free of ungated `pyo3` usage and keep `vertebra_db::arrow_shm::next_shm_name` (from `ch01`).

## Public-Seam Test Blueprint

Add focused unit tests in `crates/vertebra-mssql/src/arrow_export.rs`:
1. `decimal_export_preserves_precision_scale_negatives_nulls_and_rescales`: mixed scales (`scale 2` + `scale 4`), negative values, `NULL`, and declared `MssqlColumnMeta::with_decimal_meta(18, 4)` verify exact `DataType::Decimal128(p, s)` and `Decimal128Array` values.
2. `decimal_export_max_38_precision_and_scale_38`: verify `DECIMAL(38, 0)` max positive/negative 38-digit values and `DECIMAL(38, 38)` fractional values without overflow.
3. `decimal_export_empty_and_all_null_fallback`: verify both declared-metadata empty/all-null (`Decimal128(10, 2)`) and metadata-less empty/all-null (`Decimal128(38, 0)`).
4. `decimal_export_rejects_overflow_and_lossy_downscale`: verify `MssqlError::data` on precision overflow and non-zero fractional truncation.
5. `time64_nanosecond_export_preserves_subsecond_and_nulls`: verify `00:00:00`, `12:34:56.123456700` (100ns `TIME(7)`), `23:59:59.999999900`, and `NULL` produce `Time64NanosecondArray`.
6. `guid_export_emits_fixed_size_binary_16_with_arrow_uuid_metadata`: verify `Field` has `DataType::FixedSizeBinary(16)`, `metadata["ARROW:extension:name"] == "arrow.uuid"`, exact `Uuid::as_bytes()` payload, and `NULL` handling, plus empty result set.
7. `variant_sample_inference_exports_typed_decimal_time_uuid`: verify `ColumnType::SSVariant` / `Null` infers `Decimal128`, `Time64(Nanosecond)`, and `FixedSizeBinary(16)` with `arrow.uuid`.
8. `typed_columns_reject_mismatched_variants_and_non_16_byte_uuid_bytes`: verify `rows_to_record_batch` returns `Err(MssqlError::data(...))` for non-null `MssqlCellValue::Bytes(b)` with `b.len() != 16` in `FixedSizeBinary(16)` columns and for mismatched non-null variants (e.g., `MssqlCellValue::String` or `MssqlCellValue::Int64`) in `Decimal128`, `Time64(Nanosecond)`, and `FixedSizeBinary(16)` columns.

## Verification

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-mssql --all-targets -- -D warnings && cargo check -p vertebra-mssql --no-default-features && cargo test -p vertebra-mssql --lib arrow_export
```

## Acceptance Criteria

- `build_arrow_schema` and `rows_to_record_batch` emit `DataType::Decimal128(p, s)`, `DataType::Time64(TimeUnit::Nanosecond)`, and `DataType::FixedSizeBinary(16)` (`ARROW:extension:name = "arrow.uuid"`) for TDS `Decimaln`/`Numericn`, `Timen`, and `Guid`, returning `Err(MssqlError::data(...))` on non-16-byte `Bytes` or mismatched non-null cell variants.
- All 8 new unit tests in `arrow_export.rs` plus existing `arrow_export` tests pass with zero warnings.
- `cargo check -p vertebra-mssql --no-default-features` succeeds without `pyo3`.

## Notes & Discoveries

- Verify after `ch01` upgrade whether `tiberius::Column` exposes declared precision/scale publicly; if still internal, `MssqlColumnMeta` keeps `precision: Option<u8>` and `scale: Option<u8>` populated via `with_decimal_meta` and row-based inference covers live TDS rows losslessly.

[^mssql-arrow]: `crates/vertebra-mssql/src/arrow_export.rs::rows_to_record_batch` — Current TDS-to-Arrow schema builder and batch materializer.
[^mssql-codecs]: `crates/vertebra-mssql/src/codecs.rs::MssqlColumnMeta` — MssqlColumnMeta and MssqlQueryResult::extract_columns.
[^mssql-params]: `crates/vertebra-mssql/src/params.rs::parse_decimal_numeric` — SQL Server 38-digit decimal precision bounds and Numeric helpers.
[^mssql-cursor]: `crates/vertebra-mssql/src/cursor.rs` — Unit test sites constructing MssqlColumnMeta literals.
