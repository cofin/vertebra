---
type: Task
id: "ch07:t01"
chapter_id: ch07-wire-pgwire-and-delta-sharing
title: "Lift PG Codecs and Arrow Row Encoders to vertebra-db"
description: "Move pure-Rust PostgreSQL numeric, temporal, OID, TypeCatalog core, and BoundBatchEncoder into crates/vertebra-db/src/postgres/, re-export them in vertebra-postgres with zero behavior change, and add a zero-alloc text row encoder plus bounded VARCHAR(N) typmod mapper."
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
worksheet_format: full
depends_on: []
read_set:
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/postgres/mod.rs
  - crates/vertebra-postgres/Cargo.toml
  - crates/vertebra-postgres/src/errors.rs
  - crates/vertebra-postgres/src/result.rs
  - crates/vertebra-postgres/src/types.rs
  - crates/vertebra-postgres/src/codecs/mod.rs
  - crates/vertebra-postgres/src/codecs/numeric.rs
  - crates/vertebra-postgres/src/codecs/temporal.rs
  - crates/vertebra-postgres/src/arrow/schema.rs
  - crates/vertebra-postgres/src/arrow/import/encoder.rs
  - crates/vertebra-postgres/src/arrow/import/plan.rs
  - crates/vertebra-postgres/src/arrow/import/extract.rs
files:
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/postgres/mod.rs
  - crates/vertebra-db/src/postgres/error.rs
  - crates/vertebra-db/src/postgres/oids.rs
  - crates/vertebra-db/src/postgres/numeric.rs
  - crates/vertebra-db/src/postgres/temporal.rs
  - crates/vertebra-db/src/postgres/types.rs
  - crates/vertebra-db/src/postgres/arrow_encode.rs
  - crates/vertebra-postgres/src/errors.rs
  - crates/vertebra-postgres/src/result.rs
  - crates/vertebra-postgres/src/types.rs
  - crates/vertebra-postgres/src/codecs/mod.rs
  - crates/vertebra-postgres/src/codecs/numeric.rs
  - crates/vertebra-postgres/src/codecs/temporal.rs
  - crates/vertebra-postgres/src/arrow/import/encoder.rs
  - crates/vertebra-postgres/src/arrow/import/plan.rs
tests:
  - crates/vertebra-db/src/postgres/mod.rs
  - crates/vertebra-db/src/postgres/arrow_encode.rs
  - crates/vertebra-postgres/src/codecs/numeric.rs
  - crates/vertebra-postgres/src/arrow/import/plan.rs
estimated_loc: 1100
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: "agent:executor"
claimed_at: "2027-01-02T03:00:00Z"
commit: "3d2bd9b15"
last_verified_at: "2027-01-02T04:50:00Z"
last_verified_commit: "3d2bd9b15"
verification_evidence: "Lifted PG numeric/temporal/OID/TypeCatalog/BoundBatchEncoder codecs and added PgDataRowEncoder/BoundTextBatchEncoder/arrow_field_to_pg_type into vertebra-db::postgres; verified via 66/66 vertebra-db --no-default-features --features codecs-pg,arrow-ffi tests and 68/68 unsandboxed vertebra-postgres unit tests."
sources:
  - id: db-postgres
    resource: repo:crates/vertebra-db/src/postgres/mod.rs
    title: "Existing shared PostgreSQL codecs module in vertebra-db"
  - id: pg-numeric
    resource: repo:crates/vertebra-postgres/src/codecs/numeric.rs::encode_decimal128_binary
    title: "PostgreSQL base-10000 NUMERIC binary and text codecs"
  - id: pg-temporal
    resource: repo:crates/vertebra-postgres/src/codecs/temporal.rs::pg_days_to_ymd
    title: "PostgreSQL 2000-01-01 epoch temporal and interval codecs"
  - id: pg-types
    resource: repo:crates/vertebra-postgres/src/types.rs::TypeCatalog
    title: "PostgreSQL built-in OIDs and session TypeCatalog registry"
  - id: pg-encoder
    resource: repo:crates/vertebra-postgres/src/arrow/import/encoder.rs::BoundBatchEncoder
    title: "Zero-allocation Arrow-to-PostgreSQL binary row encoder"
  - id: pg-errors
    resource: repo:crates/vertebra-postgres/src/errors.rs::PostgresError
    title: "PostgreSQL client error categories"
tags:
  - postgres-codecs
  - vertebra-db
  - arrow
  - pgwire
---

# `ch07:t01` — Lift PG Codecs and Arrow Row Encoders to `vertebra-db`

## Objective & Scope Boundary

Move the shared pure-Rust PostgreSQL wire codecs, OID constants, `TypeCatalog` core (excluding network `discover`), and `BoundBatchEncoder` from `crates/vertebra-postgres` into `crates/vertebra-db/src/postgres/`, re-exporting them in `vertebra-postgres` with zero behavior change.

Add a sibling zero-allocation Arrow -> `Format::Text` row encoder and an `Arrow DataType -> (pg_oid, typlen, typmod)` mapper honoring explicit bounded `VARCHAR(N)` `atttypmod` Arrow field metadata.

Out of scope: network `TypeCatalog::discover` SQL queries (remain in `vertebra-postgres`), `vertebra-wire` crate scaffolding (`ch07:t02`), and any PyO3 bindings.

## Bounded Read Manifest

- `crates/vertebra-db/Cargo.toml`, `crates/vertebra-db/src/lib.rs`, `crates/vertebra-db/src/postgres/mod.rs` [^db-postgres]
- `crates/vertebra-postgres/Cargo.toml`, `crates/vertebra-postgres/src/{errors.rs,result.rs,types.rs}` [^pg-errors][^pg-types]
- `crates/vertebra-postgres/src/codecs/{mod.rs,numeric.rs,temporal.rs}` [^pg-numeric][^pg-temporal]
- `crates/vertebra-postgres/src/arrow/{schema.rs,import/encoder.rs,import/plan.rs,import/extract.rs}` [^pg-encoder]

## Symbol & Signature Contracts

Reference chapter [`spec.md`](../spec.md) §2.2 for `PgCodecError`, `PgTypeDescriptor`, `BoundBatchEncoder`, `BoundTextBatchEncoder`, and `PgDataRowEncoder`.

- `crates/vertebra-db/src/postgres/error.rs`:
  - `pub enum PgCodecError { Data(String), Protocol(String) }` implementing `std::error::Error`, `Display`, `Clone`, `Debug`, `PartialEq`, `Eq`.
  - In `crates/vertebra-postgres/src/errors.rs`, implement `From<PgCodecError> for PostgresError` mapping `Data` -> `PostgresError::Data` and `Protocol` -> `PostgresError::Protocol`.
- `crates/vertebra-db/src/postgres/oids.rs`:
  - All built-in scalar and array OID constants (`BOOL_OID`..`JSONB_OID`, `BIT_OID`, `VARBIT_OID`, `BOX_OID`, `RECORD_OID`, and all `*_ARRAY_OID`), `Format` (`Text = 0`, `Binary = 1`), `PgNumeric`, `TemporalKind`, `VectorKind`, `PG_DATE_*` / `PG_TS_*` / `PG_INTERVAL_*` / `PG_TIME_MAX_MICROS`, epoch constants (`UNIX_TO_PG_EPOCH_DAYS = 10_957`, `UNIX_TO_PG_EPOCH_MICROS = 946_684_800_000_000`, `MILLIS_PER_DAY = 86_400_000`), and lifted target-kind enums (`IntTargetKind`, `FloatTargetKind`, `StringTargetKind`, `DictKeyType`, plus `BinaryTargetKind` and `TemporalStructTarget` where needed by `BoundBatchEncoder`).
- `crates/vertebra-db/src/postgres/numeric.rs` & `temporal.rs`:
  - Lift all functions from `crates/vertebra-postgres/src/codecs/{numeric.rs,temporal.rs}` verbatim using `PgCodecError` and `PgNumeric`.
  - Gate `encode_decimal256_binary` on `#[cfg(feature = "arrow-ffi")]` so `--features codecs-pg` alone requires no Arrow crates.
- `crates/vertebra-db/src/postgres/types.rs` & `mod.rs`:
  - Lift `TypeCatalog`, `TypeInfo`, `TypeKind`, `CompositeField`, `MAX_DOMAIN_DEPTH`, and decoupled `CodecContext` (pure-Rust session formatting parameters without `PostgresConnection` or `postgres-protocol`; re-exported by `crates/vertebra-postgres/src/codecs/mod.rs`).
  - In `crates/vertebra-postgres/src/types.rs`, re-export `TypeCatalog`, `TypeInfo`, `TypeKind`, `CompositeField`, and expose `discover` via an extension trait `TypeCatalogDiscoverExt` (imported at existing call sites in `vertebra-postgres`) so no client behavior changes.
- `crates/vertebra-db/src/postgres/arrow_encode.rs` (`#[cfg(all(feature = "codecs-pg", feature = "arrow-ffi"))]`):
  - `pub fn arrow_field_to_pg_type(field: &arrow_schema::Field) -> Result<PgTypeDescriptor, PgCodecError>` mapping every supported Arrow `DataType` (`Boolean`, `Int8`/`Int16`/`Int32`/`Int64`, `UInt8`/`UInt16`/`UInt32`/`UInt64`, `Float16`/`Float32`/`Float64`, `Utf8`/`LargeUtf8`/`Utf8View`, `Binary`/`LargeBinary`/`BinaryView`/`FixedSizeBinary(16)` UUID metadata, `Decimal128(p, s)`/`Decimal256`, `Date32`/`Date64`, `Time32`/`Time64`, `Timestamp` with/without tz, `Interval`/`Duration`, `List`/`LargeList`, `Null`) to `(pg_oid, typlen, typmod)` and honoring `postgres.typmod` or `vertebra.pg.max_length` / `max_length` metadata for bounded `VARCHAR(N)` (`typmod = N + 4`) and `BPCHAR(N)`.
  - `BoundBatchEncoder<'a>`: lifted for zero-allocation binary `COPY` tuple encoding into `&mut BytesMut` with a generic fallback hook `encode_row_into_with_fallback(...)` so `crates/vertebra-postgres/src/arrow/import/plan.rs` delegates cleanly and binary `COPY` tuple encoding stays completely untouched.
  - `BoundTextBatchEncoder<'a>`: binds Arrow arrays once per `RecordBatch` and writes zero-allocation PostgreSQL `Format::Text` cells (`itoa`, `ryu`, `pg_days_to_ymd`, `encode_numeric_text`, hex `\x` `BYTEA`, ISO-8601 temporal text, `t`/`f` bool) directly into `&mut BytesMut`.
  - `PgDataRowEncoder<'a>`: unified PGWire `DataRow` encoder binding a `RecordBatch` once alongside per-column `column_formats: &[Format]` and exposing `encode_data_row_into(&self, row_idx: usize, max_field_bytes: usize, max_row_bytes: usize, ctx: &CodecContext, catalog: &TypeCatalog, out: &mut BytesMut) -> Result<(), PgCodecError>` supporting all-Text, all-Binary, and mixed per-column `Format::Binary`/`Format::Text` cells in the same `DataRow` on the same portal (truncating `out` back to pre-row mark on failure while keeping binary `COPY` tuple encoding in `BoundBatchEncoder` untouched).

## Edge Cases & Error Semantics

- Bounded `VARCHAR(N)` metadata validation: reject `N <= 0` or `N > 10_485_760` (PostgreSQL `MaxAttrSize` ceiling) with `PgCodecError::Data` instead of silently wrapping `i32` `typmod = N + 4`.
- `Decimal128(p, s)` / `Decimal256`: reject precision overflow or negative scale out of PostgreSQL `NUMERIC` bounds with `PgCodecError::Data`; preserve exact display scale trailing zeros in both binary and text formats.
- Embedded NUL bytes (`0x00`) in UTF-8 Arrow strings: reject with `PgCodecError::Data` matching existing `vertebra-postgres` behavior.
- Sub-microsecond `Time64(Nanosecond)` / `Timestamp(Nanosecond)` / `Duration(Nanosecond)`: match existing `vertebra-postgres` precision guard (reject silent truncation unless explicitly rounded or return `PgCodecError::Data`).
- `NULL` cells encode `[i32 -1]` in both binary and text `DataRow` frames; `max_field_bytes` and `max_row_bytes` enforce checked arithmetic with no buffer partial corruption on error (truncate `out` back to pre-row mark on failure).
- Feature isolation: `cargo check -p vertebra-db --no-default-features --features codecs-pg` must compile with zero Arrow or PyO3 crates; `--features codecs-pg,arrow-ffi` must compile with zero PyO3 crates.

## Public-Seam Test Blueprint

- Unit tests in `crates/vertebra-db/src/postgres/mod.rs`:
  - `numeric` binary/text round-trips (`Decimal128`, `Decimal256`, `NaN`, `±Infinity`, scale preservation, overflow rejection).
  - `temporal` leap years, BC/AD dates, `±Infinity`, `24:00:00` time bound, and interval partial-infinity rejection.
  - `TypeCatalog` built-in lookup, domain cycle detection, depth limit (`> 16`), custom type insertion, and invalidation.
- Unit tests in `crates/vertebra-db/src/postgres/arrow_encode.rs`:
  - `arrow_field_to_pg_type` covering every Arrow type plus bounded `VARCHAR(64)` (`oid = 1043, typlen = -1, typmod = 68`), unbounded `Utf8` (`oid = 25, typmod = -1`), `Decimal128(10, 2)` typmod, and invalid `max_length` rejection (`0`, `-1`, `i32::MAX`).
  - `BoundBatchEncoder`, `BoundTextBatchEncoder`, and `PgDataRowEncoder` round-trip tests encoding multi-type `RecordBatch`es (all-Binary, all-Text, and mixed per-column `Format::Binary` + `Format::Text` on the same row, with nulls, empty strings, `\x` bytes, negative numbers, `Decimal128`, dates, timestamps, intervals, dictionary arrays) and asserting exact wire bytes and rollback on `max_row_bytes` breach.
- Regression suite in `crates/vertebra-postgres`: verify all existing `vertebra-postgres` unit and Arrow `COPY` import tests pass unchanged via the re-exports.

## Verification

```bash
cargo check -p vertebra-db --no-default-features --features codecs-pg && cargo test -p vertebra-db --no-default-features --features codecs-pg,arrow-ffi && cargo test -p vertebra-postgres --lib codecs:: && cargo test -p vertebra-postgres --lib arrow::
```

## Acceptance Criteria

- `crates/vertebra-db/src/postgres/` owns `PgCodecError`, OIDs, target-kind enums (`IntTargetKind`, `FloatTargetKind`, `StringTargetKind`, `DictKeyType`), epoch constants (`UNIX_TO_PG_EPOCH_DAYS`, `UNIX_TO_PG_EPOCH_MICROS`, `MILLIS_PER_DAY`), decoupled `CodecContext`, `PgNumeric`, `Format`, `TypeCatalog` core, `numeric`, `temporal`, `BoundBatchEncoder` (binary `COPY` untouched), `BoundTextBatchEncoder`, `PgDataRowEncoder` (mixed binary/text `DataRow`), and `arrow_field_to_pg_type`.
- `crates/vertebra-db` compiles cleanly under both `--no-default-features --features codecs-pg` and `--no-default-features --features codecs-pg,arrow-ffi` with zero `pyo3` dependency.
- `crates/vertebra-postgres` re-exports lifted items and passes all existing codec and Arrow `COPY` tests without behavior regression.
- `arrow_field_to_pg_type` emits `VARCHAR_OID (1043)` with `atttypmod = N + 4` when bounded `VARCHAR(N)` Arrow field metadata is present.

## Notes & Discoveries

- `encode_decimal256_binary` uses `arrow_buffer::i256` and must stay behind `#[cfg(feature = "arrow-ffi")]` inside `crates/vertebra-db/src/postgres/numeric.rs`.
- `crates/vertebra-postgres/src/arrow/import/encoder.rs` uses `BoundColumnKind::Fallback` for nested arrays/composites/ranges; exposing a generic fallback closure/trait on `BoundBatchEncoder` keeps `vertebra-db` free of `postgres-protocol` while letting `vertebra-postgres` keep 100% of its existing fallback behavior.

[^db-postgres]: `crates/vertebra-db/src/postgres/mod.rs` — Existing shared PostgreSQL codecs module in `vertebra-db`.
[^pg-numeric]: `crates/vertebra-postgres/src/codecs/numeric.rs::encode_decimal128_binary` — PostgreSQL base-10000 `NUMERIC` binary and text codecs.
[^pg-temporal]: `crates/vertebra-postgres/src/codecs/temporal.rs::pg_days_to_ymd` — PostgreSQL `2000-01-01` epoch temporal and interval codecs.
[^pg-types]: `crates/vertebra-postgres/src/types.rs::TypeCatalog` — PostgreSQL built-in OIDs and session `TypeCatalog` registry.
[^pg-encoder]: `crates/vertebra-postgres/src/arrow/import/encoder.rs::BoundBatchEncoder` — Zero-allocation Arrow-to-PostgreSQL binary row encoder.
[^pg-errors]: `crates/vertebra-postgres/src/errors.rs::PostgresError` — PostgreSQL client error categories.
