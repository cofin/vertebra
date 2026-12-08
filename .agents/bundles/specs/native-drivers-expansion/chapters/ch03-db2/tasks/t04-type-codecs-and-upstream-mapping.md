---
type: Task
id: "ch03-db2:t04"
chapter_id: ch03-db2
title: "Implement Db2 type codecs and upstream value mapping"
description: "Add Db2SqlType, Db2ColumnMeta, Db2CellValue, Db2Param, DRDA type mapping, upstream value conversion, and qmark counting."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t02"
  - "ch03-db2:t03"
read_set:
  - "src/rs/vertebra-mssql/src/codecs.rs:1-100"
files:
  - src/rs/vertebra-db2/src/codecs.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 270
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
  - id: mssql-codecs
    resource: src/rs/vertebra-mssql/src/codecs.rs
    title: "Reference cell value enum"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - codecs
---

# Implement Db2 type codecs and upstream value mapping

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/codecs.rs` and add `pub mod codecs;` to `src/lib.rs`. Following the `vertebra-mssql` codec enum layout [^mssql-codecs], define the local column, cell, and parameter types and the only conversions to and from `justybase-db2` values [^crate-justybase-db2]. Python conversion belongs to `t05`; direct Arrow building from borrowed `Db2ValueRef<'_>` belongs to `t06`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/codecs.rs:1-100`

## Symbol & Signature Contracts

Upstream facts (`justybase-db2 0.1.0-alpha.3`): `Db2Value` and `Db2ValueRef` carry `Null`, `Boolean`, `Integer(i64)`, `Float(f64)`, `Decimal`, `Text`, `Bytes`, `Lob(Db2LobValue)`, and a hidden `ProgressiveLobReference`. There is no `Int16`, `Int32`, or `Float32` variant, and DATE, TIME, and TIMESTAMP arrive as `Text`. `Db2RowReader::columns()` returns `justybase_db2::network::ddm::ColumnDescription` (`name`, `sql_type: u16`, `length: u64`, `precision: u16`, `scale: u16`, `nullable`). `Db2LobValue` keeps its locator reference private, so local cells hold the upstream value itself.

```rust
pub enum Db2SqlType {
    Boolean, SmallInt, Integer, BigInt, Real, Double, Decimal { precision: u8, scale: u8 }, DecFloat,
    Char, VarChar, Graphic, VarGraphic, Clob, DbClob, Binary, VarBinary, Blob,
    Date, Time, Timestamp { scale: u8 }, Xml, Unknown(u16),
}

pub struct Db2ColumnMeta {
    pub name: String, pub sql_type: Db2SqlType, pub nullable: bool,
    pub display_size: Option<usize>, pub precision: Option<u8>, pub scale: Option<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Db2CellValue {
    Null, Bool(bool), Int64(i64), Float64(f64), Decimal(String), String(String), Bytes(Vec<u8>),
    Date(chrono::NaiveDate), Time(chrono::NaiveTime), Timestamp(chrono::NaiveDateTime),
    Lob(justybase_db2::Db2LobValue),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Db2Param {
    Null, Bool(bool), Int64(i64), Float64(f64), Decimal(String), String(String), Bytes(Vec<u8>),
    Date(chrono::NaiveDate), Time(chrono::NaiveTime), Timestamp(chrono::NaiveDateTime),
}

pub fn db2_sql_type_from_drda(sql_type: u16, length: u64, precision: u16, scale: u16) -> Db2SqlType;
impl Db2ColumnMeta { pub fn from_upstream(col: &justybase_db2::network::ddm::ColumnDescription) -> Self; }
pub fn cell_from_upstream(value: &justybase_db2::Db2ValueRef<'_>, column: &Db2ColumnMeta) -> Result<Db2CellValue, Db2Error>;
pub fn param_to_upstream(param: &Db2Param) -> justybase_db2::Db2Value;
pub fn count_qmark_placeholders(sql: &str) -> usize;
```

- `db2_sql_type_from_drda` clears the nullable bit (`sql_type & 0xfffe`) and maps `384` Date, `388` Time, `392` Timestamp, `404` Blob, `408` Clob, `412` DbClob, `448`/`456` VarChar, `452` Char, `464`/`472` VarGraphic, `468` Graphic, `480` Real when `length == 4` else Double, `484`/`504` Decimal, `492` BigInt, `496` Integer, `500` SmallInt, `908` VarBinary, `912` Binary, `988` Xml, `996` DecFloat, `2436` Boolean, anything else `Unknown`. `length` is required because DRDA uses one code for REAL and DOUBLE.
- `cell_from_upstream` widens integers to `Int64`, keeps `Float64`, parses `Text` into `Date`/`Time`/`Timestamp` when the column type is temporal (accepting Db2 `YYYY-MM-DD-HH.MM.SS.ffffff` and ISO forms), and copies `Lob`. `ProgressiveLobReference` returns `Db2Error::not_supported`.
- `param_to_upstream` binds `Date`, `Time`, and `Timestamp` as `Db2Value::Text` in ISO form, `Decimal` as `Db2Value::Decimal`, and `Int64` as `Db2Value::Integer`.
- `count_qmark_placeholders` skips single-quoted literals (with `''`), double-quoted identifiers, `--` comments, and `/* */` comments.

## Edge Cases & Error Semantics

- Malformed temporal text returns `Db2Error::data` naming the column.
- A temporal parameter with sub-microsecond precision truncates to microseconds.
- Unknown DRDA codes map to `Unknown(code)` and read as text.

## Public-Seam Test Blueprint

- `test_db2_sql_type_from_drda_matrix` (nullable and non-nullable codes, REAL vs DOUBLE).
- `test_cell_from_upstream_parses_temporal_text`.
- `test_cell_from_upstream_widens_integer_and_copies_lob_metadata`.
- `test_cell_from_upstream_rejects_progressive_reference`.
- `test_param_to_upstream_binds_temporals_as_text`.
- `test_count_qmark_skips_literals_identifiers_and_comments`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib codecs:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Every upstream `Db2Value` and `Db2ValueRef` variant has an explicit arm.
- Temporal columns decode to `chrono` values and temporal params bind as text.
- `src/lib.rs` declares `pub mod codecs;`.

## Notes & Discoveries

- Expose temporal text parsing helpers (`parse_db2_date`, `parse_db2_time`, `parse_db2_timestamp`) as `pub(crate)` so `arrow_export.rs` (`t06`) decodes borrowed `Db2ValueRef::Text` directly into Arrow builders without allocating `Db2CellValue`.

[^mssql-codecs]: `src/rs/vertebra-mssql/src/codecs.rs` — Reference cell value enum.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
