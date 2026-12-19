---
type: Task
id: "t08"
chapter_id: ch02-drivers-and-runtime
title: "Decode nested DuckDB timestamps by child type"
description: "Decode nested DuckDB timestamps by child type."
worksheet_format: compact
status: stable
state: completed
priority: high
verification_strategy: regression_tdd
depends_on: ["t07"]
read_set: ["src/rs/vertebra-duckdb/src/values.rs::duck_value_to_py","src/rs/vertebra-duckdb/src/inner.rs::ColumnHint","src/rs/vertebra-duckdb/src/cursor.rs::cell_to_py","src/rs/vertebra-duckdb/src/inner.rs:2328-2366"]
files: ["src/rs/vertebra-duckdb/src/values.rs","src/rs/vertebra-duckdb/src/inner.rs","src/rs/vertebra-duckdb/src/cursor.rs"]
tests: ["src/rs/vertebra-duckdb/src/values.rs"]
estimated_loc: 180
plan_revision: 2
plan_commit: "c6dca30"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 60b9a1b1
sources:
  - id: duckdb-hints
    resource: "repo:src/rs/vertebra-duckdb/src/values.rs::duck_value_to_py"
    title: "Decode nested DuckDB timestamps by child type"
tags: [compatibility]
---
# Decode nested DuckDB timestamps by child type

## Objective & Scope Boundary

Decode nested DuckDB timestamps by child type.[^duckdb-hints] Preserve unrelated driver defaults.

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/values.rs::duck_value_to_py`
- `src/rs/vertebra-duckdb/src/inner.rs::ColumnHint`
- `src/rs/vertebra-duckdb/src/cursor.rs::cell_to_py`
- `src/rs/vertebra-duckdb/src/inner.rs:2328-2366`

## Contracts & Edge Cases

Replace Copy on ColumnHint with borrowed traversal. Add Nested(Arc<arrow_schema::DataType>). Add duck_value_to_py_with_hint(py, value, hint: &ColumnHint) with the existing result type. Keep the boolean entry point for scalar callers. Use borrowed hints in cell_to_py. Retain nested field types from point query schemas. Descend lists, fixed arrays, named struct fields and map keys and values independently. Mark only timezone-bearing timestamp leaves as UTC. Preserve nulls, UUID, JSON and naive timestamps.

Extract one shared `column_hint_for_field` helper for both `inner.rs:2340-2360` and `exec.rs:183-202` and handle `LargeList`/`ListView`/`LargeListView` in `values.rs`.

## Test Matrix

Exercise point results with mixed naive and aware leaves and verify UTC offsets and pre-epoch instants. Check null elements, nested structs and map values without changing scalar decoding.

## Verification

```sh
cargo test -q --manifest-path src/rs/Cargo.toml -p vertebra-duckdb
```

## Acceptance Criteria

- [x] Exercise point results with mixed naive and aware leaves and verify UTC offsets and pre-epoch instants.
- [x] Run the listed checks and identify any skipped live cases.
