---
type: Task
id: "ch09-rust-drivers:t19"
chapter_id: ch09-rust-drivers
title: "Audit Postgres sync and async client twins"
description: "Measure duplication between Postgres sync_client.rs and async_client.rs and share non-I/O members through core structs."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t18"
read_set:
  - "src/rs/vertebra-postgres/src/sync_client.rs"
  - "src/rs/vertebra-postgres/src/async_client.rs"
files:
  - "src/rs/vertebra-postgres/src/sync_client.rs"
  - "src/rs/vertebra-postgres/src/async_client.rs"
tests:
  - "src/py/tests/unit/db/test_postgres_native_queries.py"
  - "src/py/tests/unit/db/test_postgres_native_copy.py"
  - "src/py/tests/unit/db/test_postgres_native_portals.py"
estimated_loc: 250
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
  - postgres
  - sync-async
  - audit
---

# Audit Postgres sync and async client twins

## Objective & Scope Boundary

The scout did not audit `sync_client.rs` against `async_client.rs` [^scout]. Diff the paired pyclasses (client, copy-out, copy-in, portal, Arrow stream, listener). Share non-I/O members where 40 or more lines match. Also cut R1-R4 debt found in the two files.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/sync_client.rs`
- `src/rs/vertebra-postgres/src/async_client.rs`

## Contracts & Edge Cases

- Same core-struct pattern as `t14`; no new macros.
- R1: remove re-checks of values our own Rust code produced. R2: no swallowed `Err`. R4: delete items with one repo-wide hit.
- Keep the chapter keep list. Python signatures and pyclass names stay.
- If nothing reaches the threshold, record the measured overlap in the commit message and change nothing.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Postgres Python suite subset | three test files | Pass unchanged. |
| Stub | `stubtest vertebra._postgres` | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_queries.py src/py/tests/unit/db/test_postgres_native_copy.py src/py/tests/unit/db/test_postgres_native_portals.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Overlap is measured and recorded.
- Shared members live once where the threshold is met.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
