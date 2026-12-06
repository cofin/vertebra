---
type: Task
id: "ch09-rust-drivers:t20"
chapter_id: ch09-rust-drivers
title: "Audit vertebra-db connection, dialer, and capsule code"
description: "Audit vertebra-db connection.rs, dialer.rs, and broker_capsule.rs for R1-R4 debt and cut it inside the keep list."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t11"
read_set:
  - "src/rs/vertebra-db/src/connection.rs"
  - "src/rs/vertebra-db/src/dialer.rs"
  - "src/rs/vertebra-db/src/broker_capsule.rs"
files:
  - "src/rs/vertebra-db/src/connection.rs"
  - "src/rs/vertebra-db/src/dialer.rs"
  - "src/rs/vertebra-db/src/broker_capsule.rs"
tests:
  - "src/rs/vertebra-db/tests/broker_engine_capsule_tests.rs"
estimated_loc: 200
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
  - vertebra-db
  - audit
---

# Audit vertebra-db connection, dialer, and capsule code

## Objective & Scope Boundary

The scout did not audit `vertebra-db` internals [^scout]. Look for R1 internal re-checks, R2 swallowed errors, R3 copies, and R4 dead items, and cut them.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-db/src/connection.rs`
- `src/rs/vertebra-db/src/dialer.rs`
- `src/rs/vertebra-db/src/broker_capsule.rs`

## Contracts & Edge Cases

- Keep all `unsafe` blocks and `// SAFETY:` comments in `broker_capsule.rs` unchanged.
- Keep SHM layout asserts and ring orderings (root invariants).
- Dead-item proof: one repo-wide `git grep -n -w -F` hit and a clean compile of every dependent crate.
- Record a short list of findings and actions in the commit message.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Capsule tests | `--test broker_engine_capsule_tests` | Pass. |
| Dependents | `cargo check` on all driver crates | Exit `0`. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features broker,pyo3,transport --lib --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-mysql -p vertebra-mssql -p vertebra-oracle -p vertebra-sqlite -p vertebra-duckdb --all-targets --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Findings are recorded and cut, or recorded as kept with a reason.
- No `unsafe` or `SAFETY` text changes.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
