---
type: Task
id: "ch09-rust-drivers:t04"
chapter_id: ch09-rust-drivers
title: "Add close_on_err and use it in session.rs"
description: "Add PostgresConnection::close_on_err and replace the hand-written mark_closed-then-return blocks in session.rs."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t02"
read_set:
  - "src/rs/vertebra-postgres/src/session.rs::PostgresConnection"
  - "src/rs/vertebra-postgres/src/session.rs::mark_closed"
files:
  - "src/rs/vertebra-postgres/src/session.rs"
tests:
  - "src/rs/vertebra-postgres/tests/query_protocol.rs"
  - "src/rs/vertebra-postgres/tests/postgres_wire_tests.rs"
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: da2f301d
last_verified_commit: 19dc7258
verification_evidence: "mark_closed 128->49 + query_protocol/postgres_wire_tests"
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
  - hot-path
  - readability
---

# Add close_on_err and use it in session.rs

## Objective & Scope Boundary

Replace the 128 hand-written `if let Err(err) = X { self.mark_closed(); return Err(err); }` blocks in `session.rs` with one helper (finding 2) [^scout]. Class `equivalent`. This task is on the per-query path.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/session.rs::PostgresConnection`
- `src/rs/vertebra-postgres/src/session.rs::mark_closed`

## Contracts & Edge Cases

- Add `#[inline] fn close_on_err<T>(&mut self, result: Result<T, PostgresError>) -> Result<T, PostgresError>` on `PostgresConnection`. On `Err` it calls `self.mark_closed()` and returns the error.
- Rewrite each block as `self.close_on_err(X)?;` or `let v = self.close_on_err(X)?;`.
- Leave blocks that do more than `mark_closed` before returning; they are not the pattern.
- Where `X` borrows `self` mutably, bind the result first: `let r = X; self.close_on_err(r)?`.
- `mark_closed` on decode errors stays (keep list); only the spelling changes.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pattern removed | `grep -c 'mark_closed();' session.rs` | At most the sites with extra work remain. |
| Wire behavior | `--test query_protocol --test postgres_wire_tests` | Pass unchanged. |
| Bench | `make bench-micro` before and after | No regression beyond threshold. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test query_protocol --test postgres_wire_tests --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- `close_on_err` exists once and is `#[inline]`.
- No hand-written mark-then-return block remains in `session.rs`.
- `make bench-micro` and `cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-postgres --bench postgres_native` show no regression.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
