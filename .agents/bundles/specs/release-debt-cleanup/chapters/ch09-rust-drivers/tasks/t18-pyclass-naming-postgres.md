---
type: Task
id: "ch09-rust-drivers:t18"
chapter_id: ch09-rust-drivers
title: "Drop the Py struct prefix in Postgres"
description: "Rename PySyncPostgres*/PyAsyncPostgres* Rust structs to SyncPostgres*/AsyncPostgres* without changing pyclass name= values."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t02"
read_set:
  - "src/rs/vertebra-postgres/src/sync_client.rs"
  - "src/rs/vertebra-postgres/src/async_client.rs"
  - "src/rs/vertebra-postgres/src/cursor.rs"
  - "src/rs/vertebra-postgres/src/python_pool.rs"
  - "src/rs/vertebra-postgres/src/lib.rs"
files:
  - "src/rs/vertebra-postgres/src/sync_client.rs"
  - "src/rs/vertebra-postgres/src/async_client.rs"
  - "src/rs/vertebra-postgres/src/cursor.rs"
  - "src/rs/vertebra-postgres/src/python_pool.rs"
  - "src/rs/vertebra-postgres/src/lib.rs"
tests:
  - "src/py/tests/unit/db/test_postgres_native_queries.py"
  - "src/py/tests/unit/db/test_postgres_native_pools.py"
estimated_loc: 160
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 915ae06f
last_verified_commit: 19dc7258
verification_evidence: "17 structs renamed + 0 collisions + 13-ext stubtest pass"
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
  - naming
  - pyo3
  - postgres
---

# Drop the Py struct prefix in Postgres

## Objective & Scope Boundary

Apply the `t17` rename to the Postgres pyclass structs, such as `PySyncPostgresClient` and `PyAsyncPostgresCursor` (finding 16) [^scout]. Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/sync_client.rs`
- `src/rs/vertebra-postgres/src/async_client.rs`
- `src/rs/vertebra-postgres/src/cursor.rs`
- `src/rs/vertebra-postgres/src/python_pool.rs`
- `src/rs/vertebra-postgres/src/lib.rs`

## Contracts & Edge Cases

- Same rules as `t17`.
- Check benches and `tests/` for the old names with `git grep -n -w`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Python names | `stubtest vertebra._postgres` | Pass unchanged. |
| Queries and pools | two Python test files | Pass. |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets --quiet
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._postgres
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_queries.py src/py/tests/unit/db/test_postgres_native_pools.py -q --tb=short
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- No `pub struct PySync*` or `PyAsync*` remains in `vertebra-postgres` except recorded collisions.
- Stubtest passes after `make dev-ext EXT=postgres`.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
