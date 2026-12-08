---
type: Task
id: "ch09-rust-drivers:t25"
chapter_id: ch09-rust-drivers
title: "Split Oracle cursor.rs into cursor/"
description: "Move Oracle cursor.rs into a cursor/ directory with binds, reply, callable, sync, async, and tests modules as a pure move."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t21"
read_set:
  - "src/rs/vertebra-oracle/src/cursor.rs"
files:
  - "src/rs/vertebra-oracle/src/cursor.rs"
  - "src/rs/vertebra-oracle/src/cursor/mod.rs"
  - "src/rs/vertebra-oracle/src/cursor/binds.rs"
  - "src/rs/vertebra-oracle/src/cursor/reply.rs"
  - "src/rs/vertebra-oracle/src/cursor/callable.rs"
  - "src/rs/vertebra-oracle/src/cursor/sync.rs"
  - "src/rs/vertebra-oracle/src/cursor/asynch.rs"
  - "src/rs/vertebra-oracle/src/cursor/tests.rs"
tests:
  - "src/rs/vertebra-oracle/src/cursor/tests.rs"
estimated_loc: 5100
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 312d598a
last_verified_commit: 19dc7258
verification_evidence: "cursor/ 7 submodules + 15 cursor tests"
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
  - oracle
  - file-split
---

# Split Oracle cursor.rs into cursor/

## Objective & Scope Boundary

Oracle `cursor.rs` holds about 5,100 lines, 2,300 of them inline tests (scout section 3) [^scout]. Split it.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/cursor.rs`

## Contracts & Edge Cases

- Pure move: no logic, signature, or doc-comment change. Visibility widens only to `pub(super)` or `pub(crate)`.
- The old module path keeps its public items through `pub use` in the new `mod.rs` so crate-external paths compile unchanged.
- Inline `#[cfg(test)]` modules move with the code they test.
- Commit with `git mv` for the largest piece so history follows it.
- `binds.rs`, `reply.rs`, `callable.rs`, `sync.rs`, `asynch.rs`; the `OracleCursorCore` from `t14` goes in `mod.rs` or its own `core.rs`.
- The inline test module becomes `cursor/tests.rs` behind `#[cfg(test)] mod tests;`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Oracle unit tests | `cargo test -p vertebra-oracle --lib` | Same count, all pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle --lib --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `cursor.rs` is gone.
- The test count from `--lib` is unchanged.
- The diff is moves only.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
