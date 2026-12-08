---
type: Task
id: "ch09-rust-drivers:t08"
chapter_id: ch09-rust-drivers
title: "Replace Python attribute unwraps in python_values.rs"
description: "Map getattr and extract failures on date and time objects in extract_pg_value to PostgresError::Data, fast-path exact PyDate/PyTime/PyDateTime via PyO3 C-API getters, and intern subclass attribute names."
worksheet_format: compact
status: stable
state: completed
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
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 990c89a2
last_verified_commit: 19dc7258
verification_evidence: "PyDateAccess/PyTimeAccess fast path + 0 unwraps + python_value_contract"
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

- `src/rs/vertebra-postgres/src/python_values.rs::extract_pg_value` (`:403-405,429-432,793-795`)

## Contracts & Edge Cases

- **P1 optimization (`python_values.rs:403-405,429-432,793-795`):** fast-path exact `PyDate`, `PyTime`, and `PyDateTime` values via PyO3's `PyDateAccess` and `PyTimeAccess` C-API getters (zero Python attribute lookups on exact built-in date/time types).
- For custom/subclass objects, add one private helper `fn attr<T: FromPyObject>(obj: &Bound<'_, PyAny>, name: &Bound<'_, PyString>) -> Result<T, PostgresError>` called with `pyo3::intern!(py, ...)` attribute names, mapping both `getattr` and `extract` failures to `PostgresError::Data(e.to_string())`.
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
- Exact `PyDate`/`PyTime`/`PyDateTime` values read via `PyDateAccess`/`PyTimeAccess`, and subclass lookups use `pyo3::intern!(py, ...)`.
- A new test in `python_value_contract.rs` covers the broken-subclass case and failed before the change.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
