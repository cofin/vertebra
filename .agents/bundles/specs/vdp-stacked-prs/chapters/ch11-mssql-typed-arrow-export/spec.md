---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch11-mssql-typed-arrow-export
title: "MSSQL Typed Arrow Export (Decimal128, Time64, UUID)"
description: "Export SQL Server Decimaln/Numericn, Timen, and Guid columns as native Arrow Decimal128(p, s), Time64(Nanosecond), and FixedSizeBinary(16) with arrow.uuid metadata and verified bulk-load round-trip fidelity."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch02-arrow-stream-and-c-abi
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "dd33aaeda"
last_reviewed_commit: dd33aaeda
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:26:00Z"
    commit: "dd33aaeda"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/spec.md
    title: "Master stacked-PR roadmap and R15 MSSQL typed Arrow requirement"
  - id: mssql-arrow
    resource: repo:crates/vertebra-mssql/src/arrow_export.rs::rows_to_record_batch
    title: "MSSQL TDS-to-Arrow schema builder and RecordBatch materializer"
  - id: mssql-codecs
    resource: repo:crates/vertebra-mssql/src/codecs.rs::MssqlColumnMeta
    title: "TDS column metadata and MssqlCellValue decoding"
  - id: mssql-bulk
    resource: repo:crates/vertebra-mssql/src/bulk_load.rs::MssqlColumnReader
    title: "Arrow-to-TDS BulkLoadRequest reader and encoder"
  - id: mssql-loopback-rs
    resource: repo:crates/vertebra-mssql/tests/it/tds_wire_loopback.rs
    title: "Golden TDS 7.4 Rust loopback wire test suite"
  - id: mssql-driver-tests
    resource: repo:tests/unit/db/adapters/mssql/test_driver.py
    title: "Python sync and async MSSQL driver unit tests"
  - id: okf-drivers
    resource: repo:.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "Database drivers and cloud dialers OKF guide"
  - id: okf-limitations
    resource: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
    title: "Database driver runtime caveats OKF chapter"
tags:
  - mssql
  - arrow
  - decimal128
  - time64
  - uuid
  - bulk-load
---

# Chapter 11: MSSQL Typed Arrow Export (`#735`)

<!-- truth: start -->
- Resolves `#735` (`R15`) by replacing lossy `Utf8` fallbacks in `crates/vertebra-mssql/src/arrow_export.rs` with native Arrow `Decimal128(p, s)`, `Time64(TimeUnit::Nanosecond)`, and `FixedSizeBinary(16)` with canonical `ARROW:extension:name = "arrow.uuid"` metadata [^root-spec] [^mssql-arrow].
- Captures declared decimal `(precision, scale)` on `MssqlColumnMeta` when exposed by upgraded `tiberius::Column`, and falls back deterministically to row-inferred `(precision, scale)` (or `Decimal128(38, 0)` for empty/all-null metadata-less decimal columns) [^mssql-codecs].
- Rescales per-row `tiberius::numeric::Numeric` values with checked `i128` arithmetic, handling `NULL`s, negatives, and max precision/scale `38` without silent truncation [^mssql-arrow].
- Aligns `crates/vertebra-mssql/src/bulk_load.rs` so Arrow `FixedSizeBinary(16)` fields carrying `arrow.uuid` bind to `ColumnData::Guid` (leaving raw `FixedSizeBinary` as `ColumnData::Binary`), `Decimal128` binds to `ColumnData::Numeric`, and `Time64(Nanosecond)` formats via `format_time_100ns` (`rem_euclid(86_400_000_000_000) / 100` -> `ColumnData::String("HH:MM:SS.fffffff")`) preserving 100-nanosecond `TIME(7)` fidelity on round-trip [^mssql-bulk].
- Preserves pure-Rust `--no-default-features` compilation established by `ch01` and `ArrowStreamSource` compatibility from `ch02` [^root-spec].
<!-- truth: end -->

## 1. Specification, Context & Provenance

### Problem Statement & Objectives

`crates/vertebra-mssql/src/arrow_export.rs` currently maps TDS `ColumnType::Decimaln`, `ColumnType::Numericn`, `ColumnType::Timen`, and `ColumnType::Guid` to `DataType::Utf8`, stringifying every cell into `StringArray` [^mssql-arrow]. Downstream Arrow consumers (PyArrow, Polars, DuckDB, DataFusion) lose exact decimal scale, nanosecond time semantics, and binary UUID layout, creating an asymmetry with `crates/vertebra-mssql/src/bulk_load.rs`, which already accepts `Decimal128`, `Time64(Nanosecond)`, and `FixedSizeBinary` inputs [^mssql-bulk].

This chapter updates `vertebra-mssql` to export native Arrow types for `Decimaln`/`Numericn`, `Timen`, and `Guid`, closes the UUID and 100-nanosecond `TIME(7)` round-trip gaps in `bulk_load.rs`, adds Rust wire loopback and Python driver verification, and syncs OKF documentation [^root-spec] [^okf-drivers] [^okf-limitations].

### Upstream Dependencies & Provenance

- **Depends on**: `ch02-arrow-stream-and-c-abi` (which stacks on `ch01-optional-pyo3-and-upgrades` for upgraded `tiberius` / `arrow-*` crates, `vertebra_db::arrow_shm::next_shm_name`, and optional `pyo3`) [^root-spec].
- **Source Anchors**: `arrow_export.rs` [^mssql-arrow], `codecs.rs` [^mssql-codecs], `bulk_load.rs` [^mssql-bulk], `tds_wire_loopback.rs` [^mssql-loopback-rs], and `test_driver.py` [^mssql-driver-tests].

## 2. Requirements, Concrete Contracts & Architecture

### Typed Arrow Export Mapping (`R15`)

| TDS `ColumnType` / Sample Cell | Arrow `DataType` | Field Metadata | Encoding Invariant |
| --- | --- | --- | --- |
| `Decimaln` / `Numericn` | `DataType::Decimal128(p, s)` | None | `1 <= p <= 38`, `0 <= s <= p`; checked `i128` rescale when row scale differs from `s`; `NULL` preserved as Arrow null. |
| `Timen` | `DataType::Time64(TimeUnit::Nanosecond)` | None | `num_seconds_from_midnight * 1_000_000_000 + nanosecond`; `NULL` preserved as Arrow null. |
| `Guid` | `DataType::FixedSizeBinary(16)` | `ARROW:extension:name = "arrow.uuid"` | 16-byte big-endian RFC 4122 `Uuid::as_bytes()`; `NULL` preserved as Arrow null. |
| `Null` / `Udt` / `SSVariant` | Sample-inferred | `arrow.uuid` when sample is `Uuid` | First non-null `Decimal`, `Time`, or `Uuid` sample selects the matching typed Arrow `Field` above instead of `Utf8`. |

### Column Metadata & Schema Resolution Contract

- Extend `MssqlColumnMeta` in `crates/vertebra-mssql/src/codecs.rs` with optional `precision: Option<u8>` and `scale: Option<u8>` (defaulting to `None` via helper or field defaults) [^mssql-codecs]. Populate both inside `MssqlQueryResult::extract_columns` if the upgraded `tiberius::Column` exposes decimal precision/scale; otherwise leave `None`.
- Add `column_to_arrow_field(col: &MssqlColumnMeta, rows: &[Vec<MssqlCellValue>], col_idx: usize) -> Field` in `crates/vertebra-mssql/src/arrow_export.rs` so `build_arrow_schema` attaches canonical `ARROW:extension:name = "arrow.uuid"` metadata on `Guid` columns (while keeping `column_to_arrow_data_type` returning the exact matching `DataType`) [^mssql-arrow].
- Decimal `(p, s)` resolution order for `Decimaln`/`Numericn` (and `Decimal`-typed `Udt`/`SSVariant`):
  1. Use declared `(p, s)` from `MssqlColumnMeta` when present and valid (`1 <= p <= 38`, `s <= p`).
  2. Otherwise compute `s = max(d.scale())` across non-null `MssqlCellValue::Decimal(d)` rows in the column, compute minimum precision `p = max(1, s, max_rescaled_digit_count)` clamped to `38` (using `38` if no rows or all rows are `NULL` with `s = 0`).
  3. Rescale every non-null `Numeric` to `(p, s)`: scale up by `10_i128.pow(delta)` using `checked_mul`; scale down only when dropped fractional digits are all zero (`rem == 0`); reject overflow or precision loss with `MssqlError::data`.

- **Strict typed cell validation**: Inside `rows_to_record_batch`, return `Err(MssqlError::data(...))` for any non-null `MssqlCellValue::Bytes(b)` with `b.len() != 16` in `FixedSizeBinary(16)` columns and for any mismatched non-null `MssqlCellValue` variant in `Decimal128`, `Time64(Nanosecond)`, or `FixedSizeBinary(16)` columns rather than silently coercing mismatched non-null cells to `NULL`.

### Bulk-Load Round-Trip Alignment Contract

- Update `crates/vertebra-mssql/src/bulk_load.rs` with `MssqlColumnReader::bind_field(field: &Field, col: &'a dyn Array) -> Result<Self, MssqlError>` (keeping `MssqlColumnReader::bind(col)` intact for direct callers) and route `MssqlBatchReader::bind` through `bind_field` [^mssql-bulk].
- When `field.data_type()` is `DataType::FixedSizeBinary(16)` and `field.metadata().get("ARROW:extension:name")` equals `Some("arrow.uuid")`, bind `MssqlColumnReader::Uuid(&'a FixedSizeBinaryArray)` and emit `ColumnData::Guid(Some(Uuid::from_slice(bytes)?))` / `ColumnData::Guid(None)`. Plain `FixedSizeBinary(N)` without `arrow.uuid` remains `ColumnData::Binary`.
- Preserve 100-nanosecond resolution for `MssqlColumnReader::Time64Nanosecond` via `format_time_100ns` (`rem_euclid(86_400_000_000_000) / 100` -> `ColumnData::String("HH:MM:SS.fffffff")`), replacing `format_time_micros` truncation across the export -> bulk-load round-trip.
- Verify `MssqlColumnReader::Decimal128` round-trips negative values, `NULL`s, and scale `0..=38` directly as `ColumnData::Numeric`.

### Non-Goals / Out-of-Scope

- Do not alter `Money`/`Money4` (`Float64`), `Date32`, `Timestamp(Microsecond)`, `Xml` (`Utf8`), or non-Arrow Python dict row hydration (`codecs::cell_to_py`) [^mssql-codecs].
- Do not add Arrow `Decimal256` support (SQL Server `DECIMAL`/`NUMERIC` caps precision at `38`, fitting `Decimal128`).
- Do not modify `crates/vertebra-py` `ArrowCursor` decoders unless a verified bug surfaces during testing.

### Failure Modes & Invariants

- **No silent decimal truncation or type coercion**: Overflowing `i128`, dropping non-zero fractional digits during rescaling, passing non-null `MssqlCellValue::Bytes(b)` with `b.len() != 16`, or passing a mismatched non-null cell variant in `Decimal128`, `Time64(Nanosecond)`, or `FixedSizeBinary(16)` columns must return `Err(MssqlError::data(...))`, never saturate, truncate, or coerce silently to `NULL`.
- **UUID byte-order fidelity**: Arrow `arrow.uuid` stores RFC 4122 big-endian 16 bytes (`Uuid::as_bytes()`); `bulk_load.rs` parses via `Uuid::from_slice` and lets `tiberius` perform mixed-endian TDS `UNIQUEIDENTIFIER` wire encoding.
- **Pure-Rust build invariant**: All edits in `arrow_export.rs`, `codecs.rs`, and `bulk_load.rs` must compile with `--no-default-features` (no ungated `pyo3` imports) and keep `vertebra_db::arrow_shm::next_shm_name`.
- **Zero-row and all-null stability**: Empty result sets and all-null columns must emit valid Arrow schemas (`Decimal128(p, s)`, `Time64(Nanosecond)`, `FixedSizeBinary(16)` with `arrow.uuid`) and valid zero-row `RecordBatch`es.

## 3. Documentation & OKF Knowledge Plan

Status: [2/2 files documented]

| Target File | Kind | Summary of Update |
| --- | --- | --- |
| `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` | OKF | Document MSSQL typed Arrow export (`Decimal128(p, s)`, `Time64(Nanosecond)`, `FixedSizeBinary(16)` `arrow.uuid`) and `BulkLoad` UUID/`TIME(7)` round-trip fidelity [^okf-drivers]. |
| `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` | OKF | Record SQL Server decimal metadata fallback (`Decimal128(38, 0)` when TDS column precision/scale is absent on empty/all-null sets) and `TIME(7)` 100ns bulk-load resolution [^okf-limitations]. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Task ID | Verification Strategy |
| --- | --- | --- |
| `R15` (Typed Arrow export) | `ch11:t01` | Rust unit tests in `arrow_export.rs` covering `Decimal128(p, s)` rescaling, negatives, max 38, `NULL`s, empty/all-null fallback, `Time64(Nanosecond)`, `FixedSizeBinary(16)` + `arrow.uuid`, plus pure-Rust `--no-default-features` check. |
| `R15` (Bulk-load round-trip, wire tests, docs) | `ch11:t02` | `bulk_load.rs` unit tests (`Guid` vs `Binary`, `Decimal128`, `Time64(Nanosecond)` 100ns), Rust TDS wire loopback tests in `tds_wire_loopback.rs`, Python `LoopbackTdsServer` tests in `test_driver.py`, and OKF validation. |

## 5. Implementation Plan

- [x] [dd33aae] `ch11:t01` — Export MSSQL `Decimaln`/`Numericn`, `Timen`, and `Guid` as typed Arrow `Decimal128`, `Time64(Nanosecond)`, and `FixedSizeBinary(16)` (`tasks/t01-typed-mssql-arrow-export.md`)
- [x] [dd33aae] `ch11:t02` — Align `bulk_load.rs` round-trip fidelity, add Rust/Python wire tests, and sync OKF docs (`tasks/t02-bulk-load-roundtrip-tests-and-docs.md`)

### Fast Chapter Check (`< 60s`)

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-mssql --all-targets -- -D warnings && cargo check -p vertebra-mssql --no-default-features && cargo test -p vertebra-mssql --lib && cargo test -p vertebra-mssql --test it && uv run --no-sync pytest tests/unit/db/adapters/mssql/test_driver.py -q --tb=short && uv run --no-sync ruff check tests/_support/sql_adapters/mssql.py tests/unit/db/adapters/mssql/test_driver.py && flow okf validate --strict --json && make review-check
```

Run live SQL Server Docker conformance outside this fast loop during PR closeout.

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "dd33aaeda"`, `last_reviewed_commit: "dd33aaeda"`).
- **Progress**: `2/2` tasks completed, verified (`60/60` Rust lib, `14/14` Rust TDS loopback, `63/63` Python driver tests, `stubtest`, `okf`), and approved across 2 independent XHigh reviews (`ch11:t01`, `ch11:t02`).
- **Next Task**: None (chapter closed).

[^root-spec]: `.agents/bundles/specs/vdp-stacked-prs/spec.md` — Master stacked-PR roadmap and R15 MSSQL typed Arrow requirement.
[^mssql-arrow]: `crates/vertebra-mssql/src/arrow_export.rs::rows_to_record_batch` — MSSQL TDS-to-Arrow schema builder and RecordBatch materializer.
[^mssql-codecs]: `crates/vertebra-mssql/src/codecs.rs::MssqlColumnMeta` — TDS column metadata and MssqlCellValue decoding.
[^mssql-bulk]: `crates/vertebra-mssql/src/bulk_load.rs::MssqlColumnReader` — Arrow-to-TDS BulkLoadRequest reader and encoder.
[^mssql-loopback-rs]: `crates/vertebra-mssql/tests/it/tds_wire_loopback.rs` — Golden TDS 7.4 Rust loopback wire test suite.
[^mssql-driver-tests]: `tests/unit/db/adapters/mssql/test_driver.py` — Python sync and async MSSQL driver unit tests.
[^okf-drivers]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — Database drivers and cloud dialers OKF guide.
[^okf-limitations]: `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` — Database driver runtime caveats OKF chapter.
