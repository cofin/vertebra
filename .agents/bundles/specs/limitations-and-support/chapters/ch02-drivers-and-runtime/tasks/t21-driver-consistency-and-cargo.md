---
type: Task
id: "t21"
chapter_id: ch02-drivers-and-runtime
title: "Fix MongoDB/Databricks data consistency and trim unused Cargo deps"
description: "Reject lossy MongoDB Int64->f64 and malformed Databricks decimals, preserve all MongoDB bulk errors, and remove 17 unused Cargo dependencies."
status: stable
state: completed
priority: 1
depends_on: []
worksheet_format: compact
verification_strategy: regression_tdd
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
commit: 2e5df178
claimed_by: null
claimed_at: null
estimated_loc: 220
read_set:
  - "src/rs/Cargo.toml:70-100"
  - "src/rs/vertebra-mongodb/src/arrow_export.rs:150-290"
  - "src/rs/vertebra-mongodb/src/error.rs:300-330"
  - "src/rs/vertebra-databricks/src/arrow_ipc.rs:80-110"
files:
  - "src/rs/Cargo.toml"
  - "src/rs/vertebra-mongodb/src/arrow_export.rs"
  - "src/rs/vertebra-mongodb/src/error.rs"
  - "src/rs/vertebra-databricks/src/arrow_ipc.rs"
  - "src/rs/vertebra-http/Cargo.toml"
  - "src/rs/vertebra-mongodb/Cargo.toml"
  - "src/rs/vertebra-mysql/Cargo.toml"
  - "src/rs/vertebra-oracle/Cargo.toml"
  - "src/rs/vertebra-databricks/Cargo.toml"
  - "src/rs/vertebra-db2/Cargo.toml"
  - "src/rs/vertebra-duckdb/Cargo.toml"
  - "src/rs/vertebra-mssql/Cargo.toml"
  - "src/rs/vertebra-sqlite/Cargo.toml"
  - "src/rs/vertebra-sybase/Cargo.toml"
tests:
  - "src/rs/vertebra-mongodb/src/arrow_export.rs"
  - "src/rs/vertebra-databricks/src/arrow_ipc.rs"
---
# Fix MongoDB/Databricks data consistency and trim unused Cargo deps

## Objective & Scope Boundary

Close remaining driver precision/error truncation inconsistencies and remove 17 verified unused direct Cargo dependencies plus `rustls` default-features duplication.

## Bounded Read Manifest

- `src/rs/Cargo.toml:70-100`
- `src/rs/vertebra-mongodb/src/arrow_export.rs:150-290`
- `src/rs/vertebra-mongodb/src/error.rs:300-330`
- `src/rs/vertebra-databricks/src/arrow_ipc.rs:80-110`

## Contracts & Edge Cases

Reject `Int64 -> Float64` conversion outside exact `±2^53` precision in `vertebra-mongodb/src/arrow_export.rs:157,282`. Preserve all write errors in `InsertMany`/`BulkWrite` (`vertebra-mongodb/src/error.rs:304-325`). Reject invalid/missing `DECIMAL` precision/scale in `vertebra-databricks/src/arrow_ipc.rs:80-105` instead of fabricating `Decimal128(38, 10)`. Remove the 17 unused direct Cargo dependencies (`matchit`, `multer`, `parking_lot`, `url`, `arrow-buffer` x7, `arrow-data`, `serde`, `tokio-rustls`, `webpki-root-certs`, `rustls` in oracle), add `default-features = false` on workspace `rustls`, and trim unnecessary `tokio`/`hyper` features where crates compile cleanly.

## Test Matrix

Test MongoDB `i64::MAX` to Float64 rejection, multi-error bulk write diagnostics, Databricks invalid decimal schema rejection, and `cargo check --workspace` after Cargo.toml cleanup.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -p vertebra-databricks
cargo check --manifest-path src/rs/Cargo.toml --workspace
```

## Acceptance Criteria

- [ ] MongoDB rejects lossy `Int64 -> Float64` and preserves all bulk write errors; Databricks rejects malformed decimals; all 17 unused Cargo deps removed with green `cargo check --workspace`.
