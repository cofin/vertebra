---
type: Task
id: "ch09-rust-drivers:t27"
chapter_id: ch09-rust-drivers
title: "Split DuckDB lib.rs into modules"
description: "Move DuckDB lib.rs content into inner, sql, exec, values, client, and broker modules, leaving module init in lib.rs."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t21"
read_set:
  - "src/rs/vertebra-duckdb/src/lib.rs"
files:
  - "src/rs/vertebra-duckdb/src/lib.rs"
  - "src/rs/vertebra-duckdb/src/inner.rs"
  - "src/rs/vertebra-duckdb/src/sql.rs"
  - "src/rs/vertebra-duckdb/src/exec.rs"
  - "src/rs/vertebra-duckdb/src/values.rs"
  - "src/rs/vertebra-duckdb/src/client.rs"
  - "src/rs/vertebra-duckdb/src/broker.rs"
tests:
  - "src/py/tests/unit/db/test_duckdb_driver.py"
estimated_loc: 4700
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 0601d1b8
last_verified_commit: 19dc7258
verification_evidence: "duckdb lib.rs 64L + 6 modules + 16 duckdb tests"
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
  - duckdb
  - file-split
---

# Split DuckDB lib.rs into modules

## Objective & Scope Boundary

DuckDB `lib.rs` holds about 4,750 lines (scout section 3) [^scout]. Split it so `lib.rs` keeps only module declarations and the `#[pymodule]` init.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-duckdb/src/lib.rs`

## Contracts & Edge Cases

- Pure move: no logic, signature, or doc-comment change. Visibility widens only to `pub(super)` or `pub(crate)`.
- The old module path keeps its public items through `pub use` in the new `mod.rs` so crate-external paths compile unchanged.
- Inline `#[cfg(test)]` modules move with the code they test.
- Commit with `git mv` for the largest piece so history follows it.
- `client.rs` holds the pyclasses and `impl_duckdb_client_pymethods!`; `cursor.rs` already exists and stays.
- `DUCKDB_COMPLETION_DRAINER_ATTR` stays one constant.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| DuckDB tests | `cargo test -p vertebra-duckdb` and Python driver tests | Pass. |
| Stub | `stubtest vertebra._duckdb` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-duckdb --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_duckdb_driver.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `lib.rs` is under 200 lines.
- The diff is moves only.
- Stubtest passes after `make dev-ext EXT=duckdb`.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
