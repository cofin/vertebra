---
type: Task
id: "ch09-rust-drivers:t19"
chapter_id: ch09-rust-drivers
title: "Deduplicate Postgres sync and async client twin helpers"
description: "Extract the seven measured non-I/O duplicated blocks (~170 LOC) shared by Postgres sync_client.rs and async_client.rs."
worksheet_format: compact
status: stable
state: completed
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
estimated_loc: 200
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: fc46353d
last_verified_commit: 19dc7258
verification_evidence: "7 shared helper groups + cargo clippy/check clean"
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

# Deduplicate Postgres sync and async client twin helpers

## Objective & Scope Boundary

Extract the 7 measured non-I/O duplicated blocks (~170 LOC) across `vertebra-postgres/src/sync_client.rs` and `vertebra-postgres/src/async_client.rs` [^scout]. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/sync_client.rs`
- `src/rs/vertebra-postgres/src/async_client.rs`

## Contracts & Edge Cases

- Extract the 7 measured non-I/O shared helpers (no new `macro_rules!`):
  1. `attach_client_lease` / `release_client_lease`
  2. `session_parameters_dict`
  3. `validate_no_nul_sql`, `prepare_budgeted_op`, `prepare_extended_query`, and `query_results_to_py_tuple`
  4. `extract_or_fail_pipeline_batch`
  5. `resolve_arrow_load_input`
  6. `ensure_copy_in_open` (collapsing the 8×8-line open-check blocks)
  7. `spawn_aenter_self` (collapsing the 4 identical `__aenter__` methods in `async_client.rs`)
- Keep the chapter keep list. Python signatures, return types, error messages, and pyclass names stay byte-identical.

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

- All seven shared helpers are extracted (~170 net LOC removed across `sync_client.rs` and `async_client.rs`).
- All three Python test suites and `stubtest vertebra._postgres` pass unchanged.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
