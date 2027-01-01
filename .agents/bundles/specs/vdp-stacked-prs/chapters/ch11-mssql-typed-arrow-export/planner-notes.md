# Planner Notes: `ch11-mssql-typed-arrow-export`

## Files Written

- `spec.md`
- `tasks/t01-typed-mssql-arrow-export.md`
- `tasks/t02-bulk-load-roundtrip-tests-and-docs.md`
- `planner-notes.md`

## Task Summaries

- `ch11:t01`: Extend `MssqlColumnMeta` with optional declared `(precision, scale)` and update `crates/vertebra-mssql/src/arrow_export.rs` to emit `Decimal128(p, s)` (with checked rescaling, negatives, max precision/scale 38, and empty/all-null fallback), `Time64(TimeUnit::Nanosecond)`, and `FixedSizeBinary(16)` with canonical `ARROW:extension:name = "arrow.uuid"` metadata, returning `Err(MssqlError::data(...))` on non-16-byte `Bytes` or mismatched non-null cell variants.
- `ch11:t02`: Update `crates/vertebra-mssql/src/bulk_load.rs` to bind `arrow.uuid` `FixedSizeBinary(16)` fields as `ColumnData::Guid` (leaving raw `FixedSizeBinary` as `ColumnData::Binary`) and preserve 100ns `TIME(7)` fidelity on `Time64(Nanosecond)` via `format_time_100ns` (`ColumnData::String("HH:MM:SS.fffffff")`), add Rust/Python TDS 7.4 wire loopback tests (asserting `pa.uuid()` extension type in PyArrow), and sync OKF `database-drivers-and-dialers.md` and `database-driver-limitations.md`.

## Root Spec Issues

- `crates/vertebra-mssql/src/bulk_load.rs` currently exposes `MssqlColumnReader::bind(col: &dyn Array)` without `&Field` metadata and truncates `Time64(Nanosecond)` to microseconds via `format_time_micros`; both round-trip gaps are captured explicitly in `ch11:t02` and require no root `spec.md` contract change.
- Cross-chapter dependency on `ch02-arrow-stream-and-c-abi` (for `ch01` upgraded `tiberius` / optional `pyo3` / `arrow_shm::next_shm_name` and `ch02` `ArrowStreamSource`) is recorded in `spec.md` `depends_on_chapters`; task-level `depends_on` on `ch11:t01` is left empty pending final sibling `ch02` task IDs.

## Open Questions

- Verify after `ch01` crate upgrade whether upgraded `tiberius::Column` exposes declared decimal `(precision, scale)` publicly. If not exposed, `MssqlColumnMeta` retains optional `(precision, scale)` fields and `arrow_export.rs` infers exact `(p, s)` from non-null `Numeric` values (defaulting metadata-less empty/all-null decimal columns to `Decimal128(38, 0)`).
