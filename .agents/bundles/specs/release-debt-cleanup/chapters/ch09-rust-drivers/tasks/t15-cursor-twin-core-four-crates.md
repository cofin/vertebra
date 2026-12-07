---
type: Task
id: "ch09-rust-drivers:t15"
chapter_id: ch09-rust-drivers
title: "Share cursor twin members in four crates"
description: "Audit the sync and async cursor twins in MySQL, MSSQL, Spanner, and BigQuery and move shared non-I/O members into a core struct per crate."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t13"
read_set:
  - "src/rs/vertebra-mysql/src/cursor.rs"
  - "src/rs/vertebra-mssql/src/cursor.rs"
  - "src/rs/vertebra-spanner/src/cursor.rs"
  - "src/rs/vertebra-bigquery/src/cursor.rs"
files:
  - "src/rs/vertebra-mysql/src/cursor.rs"
  - "src/rs/vertebra-mssql/src/cursor.rs"
  - "src/rs/vertebra-spanner/src/cursor.rs"
  - "src/rs/vertebra-bigquery/src/cursor.rs"
tests:
  - "src/py/tests/unit/db/test_mysql_driver.py"
  - "src/py/tests/unit/db/test_mssql_driver.py"
  - "src/py/tests/unit/db/test_spanner.py"
  - "src/py/tests/unit/db/test_bigquery.py"
estimated_loc: 320
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 9a99b23a
last_verified_commit: 19dc7258
verification_evidence: "4 EngineCursorCore structs + 43 cursor unit tests"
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
  - cursor
  - sync-async
  - audit
---

# Share cursor twin members in four crates

## Objective & Scope Boundary

The scout counted sync and async cursor twins in five crates but measured only Oracle (finding 11) [^scout]. Measure the other four and share non-I/O members through one core struct per crate. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-mysql/src/cursor.rs`
- `src/rs/vertebra-mssql/src/cursor.rs`
- `src/rs/vertebra-spanner/src/cursor.rs`
- `src/rs/vertebra-bigquery/src/cursor.rs`

## Contracts & Edge Cases

- For each crate, diff the sync and async cursor `#[pymethods]` blocks. Act only when 40 or more lines match.
- Follow the `t14` pattern: a private `<Engine>CursorCore`, delegation from each pyclass, no new macros.
- List each crate's matched and kept lines in the commit message.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Cursor behavior | four Python driver test files | Pass unchanged. |
| Stubs | stubtest for four modules | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-mysql -p vertebra-mssql -p vertebra-spanner -p vertebra-bigquery --all-targets --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_bigquery.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Each crate with 40 or more matching lines has one cursor core.
- Python signatures and stubs are unchanged.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
