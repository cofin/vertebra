---
type: Task
id: "ch02-mongodb:t10"
chapter_id: ch02-mongodb
title: "Implement Arrow column schema parsing, inference, and dotted field lookup"
description: "Create src/rs/vertebra-mongodb/src/arrow_schema.rs defining ArrowColumnType and ArrowFieldSpec with explicit schema parsing, projection-based inference, and dotted path lookup."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t09"
read_set:
  - "src/rs/vertebra-mssql/src/arrow_export.rs:1-60"
files:
  - src/rs/vertebra-mongodb/src/arrow_schema.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/arrow_schema.rs
estimated_loc: 210
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: mssql-arrow
    resource: src/rs/vertebra-mssql/src/arrow_export.rs
    title: "Arrow schema and field construction precedent"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-22 Arrow export and zero-row schema invariant"
tags:
  - rust
  - mongodb
  - arrow
---

# t10 — Implement Arrow column schema parsing, inference, and dotted field lookup

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/arrow_schema.rs` and add `pub mod arrow_schema;` to `lib.rs`. It turns explicit `(field_path, type_name)` pairs or a projection into Arrow field specs [^root-spec]. Building record batches and SHM regions lives in `t11`.

## Bounded Read Manifest

- `src/rs/vertebra-mssql/src/arrow_export.rs:1-60` — Arrow schema and field imports [^mssql-arrow].

## Symbol & Signature Contracts

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArrowColumnType { Utf8, Int32, Int64, Float64, Bool, Binary, TimestampUsUtc, Json }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrowFieldSpec {
    pub path: String,
    pub column_name: String,
    pub data_type: ArrowColumnType,
    pub nullable: bool,
}
```

- `pub fn parse_arrow_column_type(raw: &str) -> Result<ArrowColumnType, MongoError>` accepting `utf8`/`string`, `int32`, `int64`, `float64`, `bool`/`boolean`, `binary`/`bytes`, `timestamp_us_utc`/`timestamp`/`datetime`, `json` (any case).
- `pub fn parse_schema_specs(specs: &[(String, String)]) -> Result<Vec<ArrowFieldSpec>, MongoError>`
- `pub fn infer_schema_specs(docs: &[bson::Document], projection: Option<&bson::Document>) -> Result<Vec<ArrowFieldSpec>, MongoError>`
- `pub fn infer_schema_specs_from_raw(raw_docs: &[bson::RawDocumentBuf], projection: Option<&bson::Document>) -> Result<Vec<ArrowFieldSpec>, MongoError>` — infers column types by scanning `RawDocument` elements directly without decoding owned `bson::Document`s (used by `t12` streaming export when `schema` is omitted).
- `pub fn lookup_dotted_field<'a>(doc: &'a bson::Document, path: &str) -> Option<&'a bson::Bson>`
- `pub fn lookup_dotted_raw_field<'a>(doc: &'a bson::RawDocument, path: &str) -> Result<Option<bson::RawBsonRef<'a>>, MongoError>` — walks dotted path segments via `RawDocument::get(segment)` extracting only the requested field without decoding sibling fields.
- `pub fn arrow_schema_for(specs: &[ArrowFieldSpec]) -> arrow_schema::Schema` (`TimestampUsUtc` maps to `Timestamp(Microsecond, Some("UTC"))`).

## Edge Cases & Error Semantics

- Unknown type names and duplicate column names raise `ImproperConfiguration`.
- With a projection and no documents, every included key (`1` or `true`) becomes a nullable `Utf8` field; `_id` stays unless excluded (`0` or `false`).
- With neither documents, schema, nor projection, inference raises `ImproperConfiguration` asking for `schema` or `projection`.
- Inference over documents uses first-seen key order; a key with mixed types widens to `Utf8`, and `Int32` plus `Int64` widens to `Int64`.
- Dotted lookup returns `None` when an intermediate key is missing or not a document.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `arrow_schema.rs`:

1. `test_parse_column_type_aliases_and_unknown` — every alias parses; `"decimal256"` fails.
2. `test_parse_schema_specs_rejects_duplicates` — duplicate column names fail.
3. `test_infer_schema_from_projection_and_mixed_types` — `_id: 0` exclusion, mixed `Int32` and `String` widen to `Utf8`.
4. `test_infer_schema_empty_without_projection_errors` — empty input without projection fails.
5. `test_dotted_nested_field_lookup` — `"meta.owner.id"` resolves via both `lookup_dotted_field` and `lookup_dotted_raw_field`; missing intermediates return `None`.
6. `test_infer_schema_from_raw_matches_owned` — `infer_schema_specs_from_raw` produces identical `ArrowFieldSpec`s to `infer_schema_specs` across mixed types and zero-row projections.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib arrow_schema:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] Explicit schemas parse all eight column types, and `lookup_dotted_raw_field` / `infer_schema_specs_from_raw` operate directly on `RawDocument` without decoding full documents.
- [ ] Projection inference works with zero documents.
- [ ] `arrow_schema::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^mssql-arrow]: `src/rs/vertebra-mssql/src/arrow_export.rs` — Arrow schema construction precedent.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-22 Arrow export contract.
