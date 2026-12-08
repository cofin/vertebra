---
type: Task
id: "ch09-rust-drivers:t05"
chapter_id: ch09-rust-drivers
title: "Use close_on_err in portal, copy, and pipeline"
description: "Replace the hand-written mark_closed-then-return blocks in portal.rs, copy.rs, and pipeline.rs with close_on_err."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t04"
read_set:
  - "src/rs/vertebra-postgres/src/session.rs::mark_closed"
  - "src/rs/vertebra-postgres/src/portal.rs"
  - "src/rs/vertebra-postgres/src/copy.rs"
  - "src/rs/vertebra-postgres/src/pipeline.rs"
files:
  - "src/rs/vertebra-postgres/src/portal.rs"
  - "src/rs/vertebra-postgres/src/copy.rs"
  - "src/rs/vertebra-postgres/src/pipeline.rs"
tests:
  - "src/rs/vertebra-postgres/tests/portal_protocol.rs"
  - "src/rs/vertebra-postgres/tests/postgres_copy_wire_tests.rs"
  - "src/rs/vertebra-postgres/tests/pipeline_wire.rs"
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 15b81ec6
last_verified_commit: 19dc7258
verification_evidence: "portal/copy/pipeline close_on_err + 17 wire tests"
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
  - readability
---

# Use close_on_err in portal, copy, and pipeline

## Objective & Scope Boundary

Apply `close_on_err` from `t04` to the 70 portal, 23 copy, and 8 pipeline sites (finding 2) [^scout]. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/session.rs::mark_closed` (and the `close_on_err` helper added in `t04`)
- `src/rs/vertebra-postgres/src/portal.rs`
- `src/rs/vertebra-postgres/src/copy.rs`
- `src/rs/vertebra-postgres/src/pipeline.rs`

## Contracts & Edge Cases

- Same rewrite rules as `t04`.
- Make `close_on_err` `pub(crate)` if these modules cannot reach it.
- Leave blocks that do extra work before returning.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Portal | `--test portal_protocol` | Pass. |
| Copy | `--test postgres_copy_wire_tests` | Pass. |
| Pipeline | `--test pipeline_wire` | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test portal_protocol --test postgres_copy_wire_tests --test pipeline_wire --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- No hand-written mark-then-return block remains in the three files.
- All three wire test files pass.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
