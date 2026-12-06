---
type: Task
id: "ch09-rust-drivers:t08"
chapter_id: ch09-rust-drivers
title: "Replace Python attribute unwraps in python_values.rs"
description: "Map getattr and extract failures on date and time objects in extract_pg_value to PostgresError::Data instead of panicking."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch09-rust-drivers:t02"
read_set:
  - "src/rs/vertebra-postgres/src/python_values.rs::extract_pg_value"
files:
  - "src/rs/vertebra-postgres/src/python_values.rs"
  - "src/rs/vertebra-postgres/tests/python_value_contract.rs"
tests:
  - "src/rs/vertebra-postgres/tests/python_value_contract.rs"
estimated_loc: 60
plan_revision: 1
plan_commit: 83450587
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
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
  - postgres
  - ffi
  - errors
---

# Replace Python attribute unwraps in python_values.rs

## Objective & Scope Boundary

`extract_pg_value` calls `obj.getattr("year").unwrap().extract().unwrap()` and 16 similar reads (finding 4) [^scout]. A `date` or `time` subclass with a broken attribute panics across FFI. Return `PostgresError::Data` instead. Class `behavior_change`, internal: a panic is not a documented error.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/python_values.rs::extract_pg_value`

## Contracts & Edge Cases

- Add one private helper `fn attr<T: FromPyObject>(obj: &Bound<'_, PyAny>, name: &str) -> Result<T, PostgresError>` mapping both failures to `PostgresError::Data(e.to_string())`.
- Replace all 17 `getattr(..).unwrap().extract().unwrap()` reads in `python_values.rs`.
- Exact-type checks before these reads stay.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Broken subclass | a `datetime.date` subclass whose `year` property raises | `PostgresError::Data`, no panic. |
| Plain date and time | existing contract cases | Pass unchanged. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test python_value_contract --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- No `.unwrap()` remains on a Python attribute read in `python_values.rs`.
- A new test in `python_value_contract.rs` covers the broken-subclass case and failed before the change.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
