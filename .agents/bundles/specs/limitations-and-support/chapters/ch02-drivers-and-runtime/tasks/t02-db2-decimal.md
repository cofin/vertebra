---
type: Task
id: "t02"
chapter_id: ch02-drivers-and-runtime
title: "Preserve Db2 precision in Arrow batches"
description: "Preserve Db2 precision in Arrow batches."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: []
read_set: ["src/rs/vertebra-db2/src/arrow_export.rs::sql_type_to_arrow"]
files: ["src/rs/vertebra-db2/src/arrow_export.rs"]
tests: ["src/rs/vertebra-db2/src/arrow_export.rs"]
estimated_loc: 190
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 2e5df178
sources:
  - id: db2-decimal
    resource: "repo:src/rs/vertebra-db2/src/arrow_export.rs::sql_type_to_arrow"
    title: "Preserve Db2 precision in Arrow batches"
tags: [compatibility]
---
# Preserve Db2 precision in Arrow batches

## Objective & Scope Boundary

Preserve Db2 precision in Arrow batches.[^db2-decimal] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-db2/src/arrow_export.rs::sql_type_to_arrow`

## Contracts & Edge Cases

Use Decimal128(p,s) for Decimal with 1 <= p <= 38 and 0 <= s <= p. Keep unsupported metadata and DecFloat as Utf8. Add a matching Db2ColumnBuilder variant retaining precision and scale on finish and reset. Parse signed text with checked i128 digits and zero padding. Reject malformed input, nonzero discarded digits and overflow with Db2Error::data before publication.

Update `src/rs/vertebra-db2/src/runner.rs:158-161` so SQLDARD-less inferred decimals do not fail on fractional values, update `arrow_export.rs:505-511`, and fix `parse_tls_profile` (`config.rs:242-250`) plus `PoolTimeout`/`PoolExhausted` SQLSTATE mapping (`errors.rs:120-151`).

## Test Matrix

Decode two SHM batches and compare schemas and mantissas for negative fractions, zeros, null and a 31-digit value. Reject excess precision and inexact scale. Keep DecFloat text unchanged.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-db2
```

## Acceptance Criteria

- [x] Decode two SHM batches and compare schemas and mantissas for negative fractions, zeros, null and a 31-digit value.
- [x] Run the listed checks and identify any skipped live cases.
