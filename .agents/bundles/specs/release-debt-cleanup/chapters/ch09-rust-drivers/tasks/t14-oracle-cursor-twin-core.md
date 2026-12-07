---
type: Task
id: "ch09-rust-drivers:t14"
chapter_id: ch09-rust-drivers
title: "Share Oracle sync and async cursor members"
description: "Move the members of the Oracle sync and async cursor pyclasses that perform no I/O into one core struct."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t13"
read_set:
  - "src/rs/vertebra-oracle/src/cursor.rs"
  - "src/rs/vertebra-oracle/src/client.rs::impl_oracle_client_pymethods"
files:
  - "src/rs/vertebra-oracle/src/cursor.rs"
tests:
  - "src/py/tests/unit/db/test_oracle_adapter.py"
  - "src/py/tests/unit/db/test_oracle_context_notify_and_queues.py"
estimated_loc: 280
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: a0d0e987
last_verified_commit: 19dc7258
verification_evidence: "OracleCursorCore + 69 oracle lib tests"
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
  - cursor
  - sync-async
---

# Share Oracle sync and async cursor members

## Objective & Scope Boundary

The Oracle sync and async cursors share about 280 lines (finding 11) [^scout]. Move non-I/O members into one core struct both pyclasses own. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-oracle/src/cursor.rs`
- `src/rs/vertebra-oracle/src/client.rs::impl_oracle_client_pymethods`

## Contracts & Edge Cases

- Add a private `OracleCursorCore` holding the shared fields. Each pyclass holds one core and delegates getters, setters, `description`, `close`, and bind preparation to it.
- I/O methods (`execute`, `fetch*`, `callproc`) stay on each pyclass; only their pre- and post-processing moves to the core.
- Do not add a new `macro_rules!`; the existing `impl_oracle_client_pymethods!` stays as is.
- Pyclass `name=`, method names, and signatures stay unchanged.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Sync and async cursor | Oracle unit tests | Pass unchanged. |
| Stub | `stubtest vertebra._oracle` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-oracle --lib --quiet
uv run --no-sync pytest src/py/tests/unit/db/test_oracle_adapter.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- Shared cursor members live once in `OracleCursorCore`.
- `make dev-ext EXT=oracle` then stubtest pass.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
