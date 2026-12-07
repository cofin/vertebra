---
type: Task
id: "ch09-rust-drivers:t13"
chapter_id: ch09-rust-drivers
title: "Share row conversion and PEP 249 getters across cursors"
description: "Hoist rows_to_tuples and the repeated PEP 249 getter bodies shared by Spanner, BigQuery, MySQL, MSSQL, and Oracle cursors."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t12"
read_set:
  - "src/rs/vertebra-bigquery/src/cursor.rs::rows_to_tuples"
  - "src/rs/vertebra-spanner/src/cursor.rs::rows_to_tuples"
  - "src/rs/vertebra-mysql/src/cursor.rs::rows_to_tuples"
  - "src/rs/vertebra-mssql/src/cursor.rs::rows_to_tuples"
  - "src/rs/vertebra-oracle/src/cursor.rs::rows_to_tuples"
  - "src/rs/vertebra-db/src/py_cursor.rs"
files:
  - "src/rs/vertebra-db/src/py_cursor.rs"
  - "src/rs/vertebra-bigquery/src/cursor.rs"
  - "src/rs/vertebra-spanner/src/cursor.rs"
  - "src/rs/vertebra-mysql/src/cursor.rs"
  - "src/rs/vertebra-mssql/src/cursor.rs"
  - "src/rs/vertebra-oracle/src/cursor.rs"
tests:
  - "src/py/tests/unit/db/test_bigquery.py"
  - "src/py/tests/unit/db/test_spanner.py"
  - "src/py/tests/unit/db/test_mssql_driver.py"
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 99830720
last_verified_commit: 19dc7258
verification_evidence: "rows_to_tuples + BufferedCursorState getters + 63 cursor unit tests"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Parent cleanup specification and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md
    title: "Scout audit: Rust Driver Crates"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md
    title: "Chapter contracts, keep list, and invariants"
tags:
  - pyo3
  - cursor
  - duplication
---

# Share row conversion and PEP 249 getters across cursors

## Objective & Scope Boundary

Spanner and BigQuery `cursor.rs` share 447 of about 950 lines; `rows_to_tuples` exists five times (finding 10) [^scout]. Hoist the shared parts. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/cursor.rs::rows_to_tuples`
- `src/rs/vertebra-spanner/src/cursor.rs::rows_to_tuples`
- `src/rs/vertebra-mysql/src/cursor.rs::rows_to_tuples`
- `src/rs/vertebra-mssql/src/cursor.rs::rows_to_tuples`
- `src/rs/vertebra-oracle/src/cursor.rs::rows_to_tuples`
- `src/rs/vertebra-db/src/py_cursor.rs`

## Contracts & Edge Cases

- Add `pub fn rows_to_tuples<R, F>(py, rows: &[R], convert: F) -> PyResult<Py<PyList>>` (or the exact return type the five copies use), generic over the per-cell conversion closure.
- Replace each copy whose loop matches. A copy with different null or error handling stays local.
- Move PEP 249 getters (`rowcount`, `arraysize`, `description`, `lastrowid` where present) to `BufferedCursorState` methods when their bodies match across Spanner and BigQuery.
- Normalize names in a scratch diff first (`Spanner`/`BigQuery` to `X`) and port only identical blocks.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Fetch shapes | fetchone, fetchmany, fetchall per driver | Same tuples. |
| Getters | rowcount and description after DML and SELECT | Same values. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3 --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-bigquery -p vertebra-spanner -p vertebra-mysql -p vertebra-mssql -p vertebra-oracle --all-targets --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_mssql_driver.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Matching `rows_to_tuples` copies are gone.
- Spanner and BigQuery cursors share their getter bodies.
- Stubtest passes for the five crates.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
