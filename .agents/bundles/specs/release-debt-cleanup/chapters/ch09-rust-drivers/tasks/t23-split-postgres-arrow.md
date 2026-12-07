---
type: Task
id: "ch09-rust-drivers:t23"
chapter_id: ch09-rust-drivers
title: "Split Postgres arrow.rs into arrow/"
description: "Move arrow.rs into an arrow/ directory with schema, builder, IPC writer, and import submodules as a pure move."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t21"
read_set:
  - "src/rs/vertebra-postgres/src/arrow.rs"
files:
  - "src/rs/vertebra-postgres/src/arrow.rs"
  - "src/rs/vertebra-postgres/src/arrow/mod.rs"
  - "src/rs/vertebra-postgres/src/arrow/schema.rs"
  - "src/rs/vertebra-postgres/src/arrow/builder.rs"
  - "src/rs/vertebra-postgres/src/arrow/ipc_writer.rs"
  - "src/rs/vertebra-postgres/src/arrow/import/mod.rs"
  - "src/rs/vertebra-postgres/src/arrow/import/plan.rs"
  - "src/rs/vertebra-postgres/src/arrow/import/encoder.rs"
  - "src/rs/vertebra-postgres/src/arrow/import/extract.rs"
tests:
  - "src/rs/vertebra-postgres/tests/postgres_arrow_tests.rs"
  - "src/rs/vertebra-postgres/tests/postgres_arrow_import_tests.rs"
estimated_loc: 6200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 0350f49f
last_verified_commit: 19dc7258
verification_evidence: "arrow/ 8 submodules (max 1889L) + 29 arrow tests"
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
  - arrow
  - file-split
---

# Split Postgres arrow.rs into arrow/

## Objective & Scope Boundary

`arrow.rs` holds about 6,300 lines with a clean export/import seam (scout section 3) [^scout]. Split it.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/arrow.rs`

## Contracts & Edge Cases

- Pure move: no logic, signature, or doc-comment change. Visibility widens only to `pub(super)` or `pub(crate)`.
- The old module path keeps its public items through `pub use` in the new `mod.rs` so crate-external paths compile unchanged.
- Inline `#[cfg(test)]` modules move with the code they test.
- Commit with `git mv` for the largest piece so history follows it.
- Export side: `schema.rs`, `builder.rs`, `ipc_writer.rs`. Import side: `import/plan.rs`, `import/encoder.rs`, `import/extract.rs`. The two import-plan ranges the scout lists both go to `plan.rs`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Arrow tests | two test files | Pass unchanged. |
| Size | `wc -l` | No file above 2,000 lines. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_arrow_tests --test postgres_arrow_import_tests --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `arrow.rs` is gone and `arrow/` holds the listed files.
- The diff is moves only.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
