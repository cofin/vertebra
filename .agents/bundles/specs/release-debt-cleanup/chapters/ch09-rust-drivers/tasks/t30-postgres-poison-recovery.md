---
type: Task
id: "ch09-rust-drivers:t30"
chapter_id: ch09-rust-drivers
title: "Recover from mutex poison across Postgres"
description: "Switch every Postgres lock helper and bare lock().unwrap() to unwrap_or_else(PoisonError::into_inner), as PA-22 requires."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: regression_tdd
depends_on:
  - "ch09-rust-drivers:t07"
  - "ch09-rust-drivers:t22"
  - "ch09-rust-drivers:t24"
  - "ch09-rust-drivers:t34"
read_set:
  - "src/rs/vertebra-postgres/src/session/handle.rs"
  - "src/rs/vertebra-postgres/src/pool.rs"
  - "src/rs/vertebra-postgres/src/replication/supervisor.rs"
  - "src/rs/vertebra-postgres/src/replication/stream.rs"
  - "src/rs/vertebra-postgres/src/replication/mod.rs"
files:
  - "src/rs/vertebra-postgres/src/session/handle.rs"
  - "src/rs/vertebra-postgres/src/pool.rs"
  - "src/rs/vertebra-postgres/src/credentials.rs"
  - "src/rs/vertebra-postgres/src/pipeline_scope.rs"
  - "src/rs/vertebra-postgres/src/cloud/material.rs"
  - "src/rs/vertebra-postgres/src/replication/supervisor.rs"
  - "src/rs/vertebra-postgres/src/replication/stream.rs"
  - "src/rs/vertebra-postgres/src/replication/mod.rs"
  - "src/rs/vertebra-postgres/tests/physical_pool.rs"
  - "CHANGELOG.md"
tests:
  - "src/rs/vertebra-postgres/tests/physical_pool.rs"
  - "src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs"
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: fc96cdb3
last_verified_commit: 19dc7258
verification_evidence: "54 lock sites recovered + poisoned_pool_lock_recovers_for_checkout + 62 tests"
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
  - public-change
---

# Recover from mutex poison across Postgres

## Objective & Scope Boundary

PA-22 sets one poison policy: recover everywhere [^root-spec]. Postgres panics on poison in 73 places and calls bare `.lock().unwrap()` 45 times in replication (findings 3 and 4) [^scout]. Class `behavior_change`, public.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/session/handle.rs`
- `src/rs/vertebra-postgres/src/pool.rs`
- `src/rs/vertebra-postgres/src/replication/supervisor.rs`
- `src/rs/vertebra-postgres/src/replication/stream.rs`
- `src/rs/vertebra-postgres/src/replication/mod.rs`

## Contracts & Edge Cases

- Change the `t07` helpers to `unwrap_or_else(PoisonError::into_inner)`.
- Replace the `.expect("… poisoned")` sites in `credentials.rs`, `pipeline_scope.rs`, and `cloud/material.rs` the same way.
- Replace each `.lock().unwrap()` in `replication/{supervisor,stream,mod}.rs`.
- RAII `.expect("… armed")` on `Option::take` stays (keep list).
- Add a `CHANGELOG.md` entry: a panic inside a Postgres lock holder no longer poisons later calls.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Poisoned pool lock | a test that panics while holding a pool lock, then checks out | Checkout succeeds. |
| Replication | `--test postgres_replication_wire_tests` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test physical_pool --test postgres_replication_wire_tests --quiet
git grep -n -E 'poisoned"\)|lock\(\)\.unwrap\(\)' -- src/rs/vertebra-postgres/src
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- The `git grep` returns no hits.
- A new poison-recovery test passes and failed before the change.
- `CHANGELOG.md` has the PA-22 entry.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
