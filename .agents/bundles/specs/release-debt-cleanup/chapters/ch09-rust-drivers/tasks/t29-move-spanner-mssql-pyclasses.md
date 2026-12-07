---
type: Task
id: "ch09-rust-drivers:t29"
chapter_id: ch09-rust-drivers
title: "Move Spanner and MSSQL pyclasses out of lib.rs"
description: "Move the client and transaction pyclasses from the Spanner and MSSQL lib.rs files into py_client.rs so lib.rs only registers the module."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t21"
read_set:
  - "src/rs/vertebra-spanner/src/lib.rs"
  - "src/rs/vertebra-mssql/src/lib.rs"
files:
  - "src/rs/vertebra-spanner/src/lib.rs"
  - "src/rs/vertebra-spanner/src/py_client.rs"
  - "src/rs/vertebra-mssql/src/lib.rs"
  - "src/rs/vertebra-mssql/src/py_client.rs"
tests:
  - "src/py/tests/unit/db/test_spanner.py"
  - "src/py/tests/unit/db/test_mssql_driver.py"
estimated_loc: 2200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 89f80390
last_verified_commit: 19dc7258
verification_evidence: "spanner/mssql py_client.rs + 0 pyclass in lib.rs + 38 tests"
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
  - spanner
  - mssql
  - file-split
---

# Move Spanner and MSSQL pyclasses out of lib.rs

## Objective & Scope Boundary

Spanner and MSSQL keep their client pyclasses in `lib.rs`; MySQL and Oracle keep only registration there (scout section 3) [^scout]. Move them. Both crates already use `client.rs` for the engine client, so the new file is `py_client.rs`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-spanner/src/lib.rs`
- `src/rs/vertebra-mssql/src/lib.rs`

## Contracts & Edge Cases

- Pure move: no logic, signature, or doc-comment change. Visibility widens only to `pub(super)` or `pub(crate)`.
- The old module path keeps its public items through `pub use` in the new `mod.rs` so crate-external paths compile unchanged.
- Inline `#[cfg(test)]` modules move with the code they test.
- Commit with `git mv` for the largest piece so history follows it.
- `lib.rs` keeps module docs, `mod` lines, drainer constant, and `#[pymodule]` init.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Python tests | two files | Pass. |
| Stubs | `stubtest vertebra._spanner vertebra._mssql` | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-spanner -p vertebra-mssql --all-targets --quiet
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._spanner vertebra._mssql
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Each `lib.rs` holds no `#[pyclass]`.
- The diff is moves only.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
