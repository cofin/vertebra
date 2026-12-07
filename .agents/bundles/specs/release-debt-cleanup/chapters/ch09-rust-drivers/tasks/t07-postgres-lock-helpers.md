---
type: Task
id: "ch09-rust-drivers:t07"
chapter_id: ch09-rust-drivers
title: "Route Postgres session and pool locks through one method"
description: "Wrap the poison-panicking lock().expect calls in session.rs and pool.rs in one lock method per type, keeping the panic."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t06"
read_set:
  - "src/rs/vertebra-postgres/src/session.rs::SessionHandle"
  - "src/rs/vertebra-postgres/src/pool.rs"
files:
  - "src/rs/vertebra-postgres/src/session.rs"
  - "src/rs/vertebra-postgres/src/pool.rs"
tests:
  - "src/rs/vertebra-postgres/tests/physical_pool.rs"
  - "src/rs/vertebra-postgres/tests/pool_reset.rs"
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 3e312b5d
last_verified_commit: 19dc7258
verification_evidence: "session/pool lock helpers 49->3, 18->1 + pool tests"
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
  - locking
  - readability
---

# Route Postgres session and pool locks through one method

## Objective & Scope Boundary

`session.rs` has 49 and `pool.rs` 18 `.lock().expect("… poisoned")` calls (finding 3) [^scout]. Route each through one private method per owning type. Class `equivalent`: the panic behavior stays here and `t30` switches it to PA-22 poison recovery.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/session.rs::SessionHandle`
- `src/rs/vertebra-postgres/src/pool.rs`

## Contracts & Edge Cases

- Add `fn lock_inner(&self) -> MutexGuard<'_, SessionInner>` on `SessionHandle` (adjust the guard type to the real field) that keeps today's `.expect` message.
- Add the same shape of method on each `pool.rs` type that locks a `Mutex`.
- Replace every call site with the method. The method is the single place `t30` edits.
- Leave `credentials.rs`, `pipeline_scope.rs`, and `cloud/material.rs` sites to `t30`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pool | `--test physical_pool --test pool_reset` | Pass. |
| Expect count | `grep -c 'poisoned")' session.rs pool.rs` | One per helper method. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test physical_pool --test pool_reset --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Each lock site in `session.rs` and `pool.rs` uses a helper.
- Panic messages are unchanged.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
