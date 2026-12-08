---
type: Task
id: "ch09-rust-drivers:t17"
chapter_id: ch09-rust-drivers
title: "Drop the Py struct prefix in Spanner, MSSQL, BigQuery"
description: "Rename PySync*/PyAsync* Rust structs to Sync*/Async* in the Spanner, MSSQL, and BigQuery crates without changing pyclass name= values."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t10"
  - "ch09-rust-drivers:t15"
read_set:
  - "src/rs/vertebra-spanner/src/cursor.rs::PySyncSpannerCursor"
  - "src/rs/vertebra-spanner/src/lib.rs::PySyncSpannerClient"
  - "src/rs/vertebra-mssql/src/lib.rs::PySyncMSSQLClient"
  - "src/rs/vertebra-bigquery/src/lib.rs::PySyncBigQueryClient"
files:
  - "src/rs/vertebra-spanner/src/cursor.rs"
  - "src/rs/vertebra-spanner/src/lib.rs"
  - "src/rs/vertebra-spanner/src/rw_tx.rs"
  - "src/rs/vertebra-mssql/src/cursor.rs"
  - "src/rs/vertebra-mssql/src/lib.rs"
  - "src/rs/vertebra-bigquery/src/cursor.rs"
  - "src/rs/vertebra-bigquery/src/lib.rs"
tests:
  - "src/py/tests/unit/db/test_spanner.py"
  - "src/py/tests/unit/db/test_mssql_driver.py"
  - "src/py/tests/unit/db/test_bigquery.py"
estimated_loc: 120
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 69aa100e
last_verified_commit: 19dc7258
verification_evidence: "14 structs renamed + 0 collisions + 13-ext stubtest pass"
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
  - naming
  - pyo3
---

# Drop the Py struct prefix in Spanner, MSSQL, BigQuery

## Objective & Scope Boundary

Six crates name pyclass structs `Sync*`/`Async*`; four use `PySync*`/`PyAsync*` (finding 16) [^scout]. Rename the Rust structs in three crates to the majority spelling. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-spanner/src/cursor.rs::PySyncSpannerCursor`
- `src/rs/vertebra-spanner/src/lib.rs::PySyncSpannerClient`
- `src/rs/vertebra-mssql/src/lib.rs::PySyncMSSQLClient`
- `src/rs/vertebra-bigquery/src/lib.rs::PySyncBigQueryClient`

## Contracts & Edge Cases

- Rename only Rust identifiers. Every `#[pyclass(name = "...")]` value stays byte-identical.
- If a rename collides with an existing Rust type (for example an engine `SyncSpannerClient`), keep the `Py` prefix for that struct and note it.
- File names stay; `t29` moves the client pyclasses.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Python names | stubtest for `_spanner`, `_mssql`, `_bigquery` | Pass unchanged. |
| Prefix gone | `git grep -n -E 'pub struct Py(Sync|Async)' -- src/rs/vertebra-{spanner,mssql,bigquery}` | No hits, except recorded collisions. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-spanner -p vertebra-mssql -p vertebra-bigquery --all-targets --quiet
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._spanner vertebra._mssql vertebra._bigquery
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Struct names follow `Sync*`/`Async*` in the three crates.
- Stubtest passes after `make dev-ext` for each crate.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
