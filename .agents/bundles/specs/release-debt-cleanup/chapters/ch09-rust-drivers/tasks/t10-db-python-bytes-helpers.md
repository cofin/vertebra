---
type: Task
id: "ch09-rust-drivers:t10"
chapter_id: ch09-rust-drivers
title: "Hoist Python bytes and buffer extraction into vertebra-db"
description: "Add copy_bytes_like and copy_contiguous_buffer to a new vertebra-db py_bytes module and use them in the six Arrow source extractors."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t09"
read_set:
  - "src/rs/vertebra-oracle/src/client.rs::extract_oracle_arrow_input"
  - "src/rs/vertebra-sqlite/src/py_client.rs::extract_sqlite_arrow_input"
  - "src/rs/vertebra-spanner/src/lib.rs::extract_spanner_arrow_input"
  - "src/rs/vertebra-mssql/src/lib.rs::extract_arrow_ingest_source"
  - "src/rs/vertebra-bigquery/src/lib.rs::extract_arrow_ipc_bytes"
  - "src/rs/vertebra-duckdb/src/lib.rs::extract_bulk_load_source"
files:
  - "src/rs/vertebra-db/src/py_bytes.rs"
  - "src/rs/vertebra-db/src/lib.rs"
  - "src/rs/vertebra-oracle/src/client.rs"
  - "src/rs/vertebra-sqlite/src/py_client.rs"
  - "src/rs/vertebra-spanner/src/lib.rs"
  - "src/rs/vertebra-mssql/src/lib.rs"
  - "src/rs/vertebra-bigquery/src/lib.rs"
  - "src/rs/vertebra-duckdb/src/lib.rs"
tests:
  - "src/py/tests/unit/db/test_oracle_adapter.py"
  - "src/py/tests/unit/db/test_sqlite_driver.py"
  - "src/py/tests/unit/db/test_duckdb_driver.py"
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 651a7ec1
last_verified_commit: 19dc7258
verification_evidence: "vertebra-db::py_bytes + 6 drivers + 0 redis arrow deps"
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
  - vertebra-db
  - duplication
---

# Hoist Python bytes and buffer extraction into vertebra-db

## Objective & Scope Boundary

Six extractors copy `bytes`, `bytearray` under a critical section, and contiguous buffers by hand (finding 9) [^scout]. Share the copy steps and keep each extractor's source order and error type. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/client.rs::extract_oracle_arrow_input`
- `src/rs/vertebra-sqlite/src/py_client.rs::extract_sqlite_arrow_input`
- `src/rs/vertebra-spanner/src/lib.rs::extract_spanner_arrow_input`
- `src/rs/vertebra-mssql/src/lib.rs::extract_arrow_ingest_source`
- `src/rs/vertebra-bigquery/src/lib.rs::extract_arrow_ipc_bytes`
- `src/rs/vertebra-duckdb/src/lib.rs::extract_bulk_load_source`

## Contracts & Edge Cases

- New `vertebra-db/src/py_bytes.rs` under `#[cfg(feature = "pyo3")]`, declared in `lib.rs`.
- `pub fn copy_bytes_like(source: &Bound<'_, PyAny>) -> Option<Vec<u8>>` reads `PyBytes`, then `PyByteArray` inside `with_critical_section`. Move the existing `// SAFETY:` comment with the code.
- `pub fn copy_contiguous_buffer(source: &Bound<'_, PyAny>) -> PyResult<Option<Vec<u8>>>` returns `Ok(None)` when the object has no buffer, and an error when the buffer is not C-contiguous.
- Oracle, SQLite, DuckDB, and MSSQL call `copy_bytes_like`, then their own `read_bytes` step where one exists, then `copy_contiguous_buffer`, in today's order.
- Spanner and BigQuery call only `copy_contiguous_buffer`; their accepted types stay unchanged. Keep their error message text.
- The module uses no Arrow types, so the Redis and Valkey builds stay Arrow-free.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| bytes, bytearray, memoryview, read_bytes object | per-driver Python bulk-load tests | Accepted as today. |
| Non-contiguous buffer | Spanner and BigQuery | Same error text. |
| Unsupported type | `object()` | Same interface error. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3 --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-oracle -p vertebra-sqlite -p vertebra-spanner -p vertebra-mssql -p vertebra-bigquery -p vertebra-duckdb --all-targets --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_sqlite_driver.py src/py/tests/unit/db/test_duckdb_driver.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- No extractor holds its own `PyByteArray` critical-section copy.
- Accepted source types per driver are unchanged.
- Run `make dev-ext EXT=<name>` for the six crates before the Python tests; stubtest passes.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
