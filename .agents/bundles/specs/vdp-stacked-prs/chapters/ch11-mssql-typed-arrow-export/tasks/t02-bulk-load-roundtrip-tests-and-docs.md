---
type: Task
id: "ch11:t02"
chapter_id: ch11-mssql-typed-arrow-export
title: "Align bulk_load round-trip, wire tests, and OKF docs"
description: "Update bulk_load.rs for arrow.uuid FixedSizeBinary(16) Guid binding and 100ns Time64 fidelity, add Rust and Python loopback tests for typed MSSQL Arrow export, and update OKF driver docs."
status: stable
state: completed
priority: P2
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch11:t01"
read_set:
  - .agents/bundles/specs/vdp-stacked-prs/chapters/ch11-mssql-typed-arrow-export/spec.md
  - crates/vertebra-mssql/src/bulk_load.rs
  - crates/vertebra-mssql/src/arrow_export.rs
  - crates/vertebra-mssql/tests/it/tds_wire_loopback.rs
  - tests/_support/sql_adapters/mssql.py
  - tests/unit/db/adapters/mssql/test_driver.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
files:
  - crates/vertebra-mssql/src/bulk_load.rs
  - crates/vertebra-mssql/tests/it/tds_wire_loopback.rs
  - tests/_support/sql_adapters/mssql.py
  - tests/unit/db/adapters/mssql/test_driver.py
  - .agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
  - .agents/bundles/knowledge/domains/data/database-driver-limitations.md
tests:
  - crates/vertebra-mssql/src/bulk_load.rs
  - crates/vertebra-mssql/tests/it/tds_wire_loopback.rs
  - tests/unit/db/adapters/mssql/test_driver.py
estimated_loc: 260
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T02:44:00Z"
commit: "dd33aaeda"
last_verified_commit: "dd33aaeda"
last_verified_at: "2027-01-02T03:25:35Z"
verification_evidence: "cargo test -p vertebra-mssql --test it (14/14), pytest test_driver.py (63/63), stubtest + okf + review-check PASS"
sources:
  - id: mssql-bulk
    resource: repo:crates/vertebra-mssql/src/bulk_load.rs::MssqlColumnReader
    title: "Arrow-to-TDS BulkLoad reader binding columns without Field metadata"
  - id: mssql-loopback-rs
    resource: repo:crates/vertebra-mssql/tests/it/tds_wire_loopback.rs
    title: "Rust TDS 7.4 loopback wire test harness"
  - id: mssql-loopback-py
    resource: repo:tests/_support/sql_adapters/mssql.py::LoopbackTdsServer
    title: "Python TDS 7.4 loopback server helper"
  - id: mssql-driver-tests
    resource: repo:tests/unit/db/adapters/mssql/test_driver.py
    title: "Python MSSQL sync and async driver unit tests"
  - id: okf-drivers
    resource: repo:.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md
    title: "Database drivers OKF guide"
  - id: okf-limitations
    resource: repo:.agents/bundles/knowledge/domains/data/database-driver-limitations.md
    title: "Database driver limitations OKF chapter"
tags:
  - mssql
  - bulk-load
  - arrow
  - tests
  - docs
---

# `ch11:t02` — Align `bulk_load.rs` Round-Trip, Wire Tests, and OKF Docs

## Objective & Scope Boundary

Verify and align `crates/vertebra-mssql/src/bulk_load.rs` so Arrow batches exported by `ch11:t01` (`Decimal128(p, s)`, `Time64(Nanosecond)`, and `FixedSizeBinary(16)` with `ARROW:extension:name = "arrow.uuid"`) round-trip cleanly into TDS `ColumnData` tokens, then add Rust wire loopback tests, Python driver unit tests, and OKF documentation updates [^mssql-bulk] [^mssql-loopback-rs] [^mssql-driver-tests].

## Bounded Read Manifest

- `crates/vertebra-mssql/src/bulk_load.rs` — `MssqlColumnReader`, `MssqlBatchReader`, `format_time_micros`, and `record_batch_to_token_rows` [^mssql-bulk].
- `crates/vertebra-mssql/tests/it/tds_wire_loopback.rs` — TDS `COLMETADATA` / `ROW` packet helpers and `tds_vtbarrow_shm_export_and_bulk_load_roundtrip` [^mssql-loopback-rs].
- `tests/_support/sql_adapters/mssql.py` — `TdsWireBuilder` and `LoopbackTdsServer` [^mssql-loopback-py].
- `tests/unit/db/adapters/mssql/test_driver.py` — Arrow export tests for `SyncMSSQLDriver` and `AsyncMSSQLDriver` [^mssql-driver-tests].
- `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` and `database-driver-limitations.md` — present-tense OKF docs [^okf-drivers] [^okf-limitations].

## Contracts & Edge Cases

- **`bulk_load.rs` UUID vs Binary Distinction**:
  - Add `MssqlColumnReader::Uuid(&'a FixedSizeBinaryArray)` and `MssqlColumnReader::bind_field(field: &Field, col: &'a dyn Array) -> Result<Self, MssqlError>` (keeping `MssqlColumnReader::bind(col)` intact for direct array binding) [^mssql-bulk].
  - Update `MssqlBatchReader::bind(batch, indices)` to call `MssqlColumnReader::bind_field(batch.schema_ref().field(idx), batch.column(idx).as_ref())` for every bound column.
  - When `field.data_type() == &DataType::FixedSizeBinary(16)` and `field.metadata().get("ARROW:extension:name").map(String::as_str) == Some("arrow.uuid")`, emit `ColumnData::Guid(Some(Uuid::from_slice(bytes)?))` / `ColumnData::Guid(None)`.
  - Keep plain `FixedSizeBinary(16)` without `arrow.uuid` metadata bound as `ColumnData::Binary` so raw 16-byte hashes do not silently become `UNIQUEIDENTIFIER`.
- **`bulk_load.rs` `Time64(Nanosecond)` 100ns Fidelity**:
  - Replace microsecond truncation in `MssqlColumnReader::Time64Nanosecond` with `format_time_100ns` (`rem_euclid(86_400_000_000_000) / 100` -> `ColumnData::String("HH:MM:SS.fffffff")`), preserving SQL Server `TIME(7)` 7-digit 100-nanosecond resolution across export -> bulk load round-trip.
- **`bulk_load.rs` `Decimal128` Fidelity**:
  - Verify `Decimal128(p, s)` (`0 <= s <= 38`) emits `ColumnData::Numeric(Some(Numeric::new_with_scale(val, s as u8)))` / `ColumnData::Numeric(None)` matching `arrow_export.rs` output bit-for-bit.
- **TDS Loopback Harnesses**:
  - Extend `crates/vertebra-mssql/tests/it/tds_wire_loopback.rs` and `tests/_support/sql_adapters/mssql.py` with a synthetic TDS 7.4 result set carrying `Decimaln` (`0x6A`), `Timen` (`0x29`, scale 7), and `Guid` (`0x24`, mixed-endian 16 bytes) including `NULL`s and negative decimals [^mssql-loopback-rs] [^mssql-loopback-py].
- **OKF Sync**:
  - Update `database-drivers-and-dialers.md` and `database-driver-limitations.md` in present tense with zero standalone `---` rules and valid `repo:` source citations [^okf-drivers] [^okf-limitations].

## Test Matrix

| Test Location | Scenario | Key Assertions |
| --- | --- | --- |
| `crates/vertebra-mssql/src/bulk_load.rs` | Exported `RecordBatch` (`Decimal128`, `Time64(ns)`, `arrow.uuid` `FixedSizeBinary(16)`, plain `FixedSizeBinary(16)`) -> `record_batch_to_token_rows` | `ColumnData::Numeric`, `ColumnData::String("HH:MM:SS.fffffff")` via `format_time_100ns` (7-digit 100ns ticks), `ColumnData::Guid(Some(uuid))` for `arrow.uuid`, `ColumnData::Binary` for plain `FixedSizeBinary(16)`, and typed `None` for `NULL`s. |
| `crates/vertebra-mssql/tests/it/tds_wire_loopback.rs` | Wire `SELECT_TYPED_ARROW` -> `select_to_arrow` (inline & SHM) -> `decode_shm_arrow_batches` -> `load_from_arrow_shm` | Arrow schema has `Decimal128`, `Time64(Nanosecond)`, `FixedSizeBinary(16)` with `ARROW:extension:name = "arrow.uuid"`; decoded values match wire bytes; bulk load sends `PKT_BULK_LOAD` (`0x07`). |
| `tests/unit/db/adapters/mssql/test_driver.py` | `SyncMSSQLDriver` & `AsyncMSSQLDriver` `select_to_arrow("SELECT_TYPED_ARROW")` -> PyArrow `pa.ipc.open_stream` / `cursor.to_pyarrow()` | PyArrow schema reports `pa.decimal128(...)`, `pa.time64("ns")`, and `field.type == pa.uuid()` (`field.type.storage_type == pa.binary(16)`, `field.type.extension_name == "arrow.uuid"`); `to_pylist()` yields `Decimal`, `datetime.time` / nanoseconds, and `uuid.UUID` / `None`, while `.storage.to_pylist()` yields 16-byte `UUID.bytes` / `None`. |

## Verification

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-mssql --all-targets -- -D warnings && cargo check -p vertebra-mssql --no-default-features && cargo test -p vertebra-mssql --lib bulk_load && cargo test -p vertebra-mssql --test it && uv run --no-sync pytest tests/unit/db/adapters/mssql/test_driver.py -q --tb=short && uv run --no-sync ruff check tests/_support/sql_adapters/mssql.py tests/unit/db/adapters/mssql/test_driver.py && flow okf validate --strict --json && make review-check
```

## Acceptance Criteria

- `MssqlBatchReader::bind` maps `FixedSizeBinary(16)` + `arrow.uuid` to `ColumnData::Guid`, plain `FixedSizeBinary(16)` to `ColumnData::Binary`, `Decimal128` to `ColumnData::Numeric`, and `Time64(Nanosecond)` via `format_time_100ns` (`rem_euclid(86_400_000_000_000) / 100` -> `ColumnData::String("HH:MM:SS.fffffff")`) without microsecond truncation.
- Rust `tds_wire_loopback.rs` and Python `test_driver.py` (asserting `field.type == pa.uuid()`, `field.type.storage_type == pa.binary(16)`, `field.type.extension_name == "arrow.uuid"`, `to_pylist()` yielding `uuid.UUID` / `None`, and `.storage.to_pylist()` yielding 16-byte `UUID.bytes`) both pass against synthetic TDS 7.4 wire frames containing `Decimaln`, `Timen`, and `Guid` values and `NULL`s.
- OKF `database-drivers-and-dialers.md` and `database-driver-limitations.md` reflect the typed Arrow export and pass `flow okf validate --strict --json` and `make review-check`.

[^mssql-bulk]: `crates/vertebra-mssql/src/bulk_load.rs::MssqlColumnReader` — Arrow-to-TDS BulkLoad reader binding columns without Field metadata.
[^mssql-loopback-rs]: `crates/vertebra-mssql/tests/it/tds_wire_loopback.rs` — Rust TDS 7.4 loopback wire test harness.
[^mssql-loopback-py]: `tests/_support/sql_adapters/mssql.py::LoopbackTdsServer` — Python TDS 7.4 loopback server helper.
[^mssql-driver-tests]: `tests/unit/db/adapters/mssql/test_driver.py` — Python MSSQL sync and async driver unit tests.
[^okf-drivers]: `.agents/bundles/knowledge/domains/data/database-drivers-and-dialers.md` — Database drivers OKF guide.
[^okf-limitations]: `.agents/bundles/knowledge/domains/data/database-driver-limitations.md` — Database driver limitations OKF chapter.
