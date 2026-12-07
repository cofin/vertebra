---
type: Task
id: "ch09-rust-drivers:t16"
chapter_id: ch09-rust-drivers
title: "Add SqliteClientError constructors"
description: "Add SqliteClientError::data constructors and replace the 48 struct literals with code None across the SQLite crate."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t12"
read_set:
  - "src/rs/vertebra-sqlite/src/errors.rs::SqliteClientError"
files:
  - "src/rs/vertebra-sqlite/src/errors.rs"
  - "src/rs/vertebra-sqlite/src/py_client.rs"
  - "src/rs/vertebra-sqlite/src/arrow_bridge.rs"
  - "src/rs/vertebra-sqlite/src/value.rs"
  - "src/rs/vertebra-sqlite/src/worker.rs"
tests:
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs"
  - "src/py/tests/unit/db/test_sqlite_driver.py"
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: aec55738
last_verified_commit: 19dc7258
verification_evidence: "SqliteClientError constructors + 40 sqlite tests"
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
  - sqlite
  - errors
  - readability
---

# Add SqliteClientError constructors

## Objective & Scope Boundary

`SqliteClientError::Data { message, code: None, sqlstate: Some("22000") }` is written out 48 times (finding 18) [^scout]. Add constructors. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/errors.rs::SqliteClientError`

## Contracts & Edge Cases

- Add `pub fn data(message: impl Into<String>) -> Self` for `sqlstate: Some("22000")`, and `pub fn data_with_state(message: impl Into<String>, sqlstate: &'static str) -> Self` for other states.
- Replace each literal with `code: None`. Literals with a real `code` stay.
- Error messages and sqlstates stay identical.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Data errors | `sqlite_client.rs` and Python SQLite tests | Same message and sqlstate. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --test sqlite_client --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_sqlite_driver.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- No `code: None,` literal remains outside `errors.rs`.
- `make dev-ext EXT=sqlite` then stubtest pass.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
