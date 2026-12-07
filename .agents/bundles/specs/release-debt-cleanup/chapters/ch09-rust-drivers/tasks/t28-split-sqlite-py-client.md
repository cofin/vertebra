---
type: Task
id: "ch09-rust-drivers:t28"
chapter_id: ch09-rust-drivers
title: "Split SQLite py_client.rs into modules"
description: "Move SQLite py_client.rs content into broker, cursor, and client modules as a pure move."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t21"
read_set:
  - "src/rs/vertebra-sqlite/src/py_client.rs"
  - "src/rs/vertebra-sqlite/src/lib.rs"
files:
  - "src/rs/vertebra-sqlite/src/py_client.rs"
  - "src/rs/vertebra-sqlite/src/broker.rs"
  - "src/rs/vertebra-sqlite/src/cursor.rs"
  - "src/rs/vertebra-sqlite/src/client.rs"
  - "src/rs/vertebra-sqlite/src/lib.rs"
tests:
  - "src/rs/vertebra-sqlite/tests/sqlite_client.rs"
  - "src/py/tests/unit/db/test_sqlite_driver.py"
estimated_loc: 2300
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 56d989d3
last_verified_commit: 19dc7258
verification_evidence: "sqlite broker/cursor/client split + 40 sqlite tests"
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
  - file-split
---

# Split SQLite py_client.rs into modules

## Objective & Scope Boundary

SQLite `py_client.rs` holds about 2,300 lines (scout section 3) [^scout]. Split it into `broker.rs`, `cursor.rs`, and `client.rs`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/py_client.rs`
- `src/rs/vertebra-sqlite/src/lib.rs`

## Contracts & Edge Cases

- Pure move: no logic, signature, or doc-comment change. Visibility widens only to `pub(super)` or `pub(crate)`.
- The old module path keeps its public items through `pub use` in the new `mod.rs` so crate-external paths compile unchanged.
- Inline `#[cfg(test)]` modules move with the code they test.
- Commit with `git mv` for the largest piece so history follows it.
- Delete `py_client.rs` after the move and update `lib.rs` module declarations.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| SQLite tests | Rust and Python | Pass. |
| Stub | `stubtest vertebra._sqlite` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-sqlite --test sqlite_client --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_sqlite_driver.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `py_client.rs` is gone.
- The diff is moves only.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
