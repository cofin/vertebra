---
type: Task
id: "ch09-rust-drivers:t24"
chapter_id: ch09-rust-drivers
title: "Split Postgres portal.rs and copy.rs"
description: "Move portal.rs and copy.rs into portal/ and copy/ directories and move copy's impl SessionHandle block into session/handle.rs."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t22"
read_set:
  - "src/rs/vertebra-postgres/src/portal.rs"
  - "src/rs/vertebra-postgres/src/copy.rs"
  - "src/rs/vertebra-postgres/src/session/handle.rs"
files:
  - "src/rs/vertebra-postgres/src/portal.rs"
  - "src/rs/vertebra-postgres/src/portal/mod.rs"
  - "src/rs/vertebra-postgres/src/portal/row.rs"
  - "src/rs/vertebra-postgres/src/portal/arrow_select.rs"
  - "src/rs/vertebra-postgres/src/portal/arrow_stream.rs"
  - "src/rs/vertebra-postgres/src/portal/arrow_async.rs"
  - "src/rs/vertebra-postgres/src/copy.rs"
  - "src/rs/vertebra-postgres/src/copy/mod.rs"
  - "src/rs/vertebra-postgres/src/copy/binary.rs"
  - "src/rs/vertebra-postgres/src/copy/copy_out.rs"
  - "src/rs/vertebra-postgres/src/copy/copy_in.rs"
  - "src/rs/vertebra-postgres/src/copy/arrow_target.rs"
  - "src/rs/vertebra-postgres/src/session/handle.rs"
tests:
  - "src/rs/vertebra-postgres/tests/portal_protocol.rs"
  - "src/rs/vertebra-postgres/tests/postgres_copy_wire_tests.rs"
  - "src/rs/vertebra-postgres/tests/postgres_copy_codec_tests.rs"
estimated_loc: 6400
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: b3d2dfb0
last_verified_commit: 19dc7258
verification_evidence: "portal/ + copy/ + session/copy.rs + 18 portal/copy tests"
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
  - file-split
---

# Split Postgres portal.rs and copy.rs

## Objective & Scope Boundary

`portal.rs` (about 3,300 lines) and `copy.rs` (about 3,200) split along the scout seams [^scout].

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/portal.rs`
- `src/rs/vertebra-postgres/src/copy.rs`
- `src/rs/vertebra-postgres/src/session/handle.rs`

## Contracts & Edge Cases

- Pure move: no logic, signature, or doc-comment change. Visibility widens only to `pub(super)` or `pub(crate)`.
- The old module path keeps its public items through `pub use` in the new `mod.rs` so crate-external paths compile unchanged.
- Inline `#[cfg(test)]` modules move with the code they test.
- Commit with `git mv` for the largest piece so history follows it.
- `portal/`: `row.rs`, `arrow_select.rs`, `arrow_stream.rs`, `arrow_async.rs`.
- `copy/`: `binary.rs`, `copy_out.rs`, `copy_in.rs`, `arrow_target.rs`.
- The `impl SessionHandle` block at the end of `copy.rs` moves into a new `session/copy.rs` if `handle.rs` would pass 2,600 lines; otherwise into `handle.rs`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Portal and copy tests | three test files | Pass unchanged. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test portal_protocol --test postgres_copy_wire_tests --test postgres_copy_codec_tests --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `portal.rs` and `copy.rs` are gone.
- No `impl SessionHandle` block remains under `copy/`.
- The diff is moves only.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
