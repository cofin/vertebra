---
type: Task
id: "ch09-rust-drivers:t11"
chapter_id: ch09-rust-drivers
title: "Dedupe civil_from_days, shm names, and comment strippers"
description: "Share civil_from_days, replace next_<engine>_shm_name wrappers with next_shm_name, and merge identical strip_leading_sql_comments bodies."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t10"
read_set:
  - "src/rs/vertebra-db/src/py_broker.rs::next_shm_name"
  - "src/rs/vertebra-mysql/src/arrow_ipc.rs::civil_from_days"
  - "src/rs/vertebra-sqlite/src/arrow_bridge.rs::civil_from_days"
  - "src/rs/vertebra-spanner/src/arrow_ipc.rs::civil_from_days"
  - "src/rs/vertebra-bigquery/src/codec.rs::strip_leading_sql_comments"
  - "src/rs/vertebra-mysql/src/protocol.rs::strip_leading_sql_comments"
  - "src/rs/vertebra-oracle/src/client.rs::strip_leading_sql_comments"
files:
  - "src/rs/vertebra-db/src/lib.rs"
  - "src/rs/vertebra-db/src/civil.rs"
  - "src/rs/vertebra-db/src/sql_text.rs"
  - "src/rs/vertebra-mysql/src/arrow_ipc.rs"
  - "src/rs/vertebra-mysql/src/protocol.rs"
  - "src/rs/vertebra-sqlite/src/arrow_bridge.rs"
  - "src/rs/vertebra-spanner/src/arrow_ipc.rs"
  - "src/rs/vertebra-bigquery/src/arrow_ipc.rs"
  - "src/rs/vertebra-bigquery/src/codec.rs"
  - "src/rs/vertebra-mssql/src/arrow_export.rs"
  - "src/rs/vertebra-oracle/src/client.rs"
tests:
  - "src/rs/vertebra-db/src/civil.rs"
  - "src/rs/vertebra-db/src/sql_text.rs"
estimated_loc: 150
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 434534c0
last_verified_commit: 19dc7258
verification_evidence: "civil_from_days + next_shm_name + sql_text + 6 db lib tests"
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
  - duplication
---

# Dedupe civil_from_days, shm names, and comment strippers

## Objective & Scope Boundary

Merge the small cross-crate utilities from finding 13 [^scout]. Savepoint validators and drainer constants stay per engine (keep list). Class `equivalent`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_broker.rs::next_shm_name`
- `src/rs/vertebra-mysql/src/arrow_ipc.rs::civil_from_days`
- `src/rs/vertebra-sqlite/src/arrow_bridge.rs::civil_from_days`
- `src/rs/vertebra-spanner/src/arrow_ipc.rs::civil_from_days`
- `src/rs/vertebra-bigquery/src/codec.rs::strip_leading_sql_comments`
- `src/rs/vertebra-mysql/src/protocol.rs::strip_leading_sql_comments`
- `src/rs/vertebra-oracle/src/client.rs::strip_leading_sql_comments`

## Contracts & Edge Cases

- New `vertebra-db/src/civil.rs`, not feature-gated (no dependencies): `pub const fn civil_from_days(z: i64) -> (i64, u32, u32)`. MySQL and SQLite cast at the call site. Move one existing unit test with it.
- Delete `next_mysql_shm_name`, `next_spanner_shm_name`, `next_bigquery_shm_name`, and `next_mssql_shm_name` (the scout counted five; confirm with `git grep -n -E 'fn next_[a-z]+_shm_name' -- src/rs`). Call `vertebra_db::py_broker::next_shm_name(PREFIX, SEP)` with each crate's current prefix and separator in a `const`.
- Diff the three `strip_leading_sql_comments` bodies. Move only byte-identical bodies to `vertebra-db/src/sql_text.rs` (not gated). A body that handles MySQL `#` comments or other dialect syntax stays local.
- Add unit tests in `sql_text.rs` for `--`, `/* */`, leading whitespace, and an unterminated block comment.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Dates | `civil_from_days` for 0, -1, 19723 | Same tuples as before. |
| Shm names | each driver | Same prefix and separator. |
| Comment strip | four cases | Same output as each old body. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --lib --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-mysql -p vertebra-sqlite -p vertebra-spanner -p vertebra-bigquery -p vertebra-mssql -p vertebra-oracle --all-targets --quiet
```

Before any Python test or stubtest, rebuild each touched extension with `make dev-ext EXT=<name>`.

## Acceptance Criteria

- One `civil_from_days` and one shm-name generator remain.
- Every merged comment stripper was byte-identical; any kept local body is named in the commit message with the difference.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
