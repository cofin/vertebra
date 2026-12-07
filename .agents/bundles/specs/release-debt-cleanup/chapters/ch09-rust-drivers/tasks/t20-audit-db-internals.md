---
type: Task
id: "ch09-rust-drivers:t20"
chapter_id: ch09-rust-drivers
title: "Cut vertebra-db connection, dialer, capsule, and cursor debt"
description: "Cut dead verifier fields, repeated mTLS/Azure/SigV4 boilerplate, allocation waste in broker_capsule.rs, and LRU/fetchmany/fetchall overhead in py_cursor.rs."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch09-rust-drivers:t13"
read_set:
  - "src/rs/vertebra-db/src/connection.rs"
  - "src/rs/vertebra-db/src/dialer.rs"
  - "src/rs/vertebra-db/src/broker_capsule.rs"
  - "src/rs/vertebra-db/src/py_cursor.rs"
files:
  - "src/rs/vertebra-db/src/connection.rs"
  - "src/rs/vertebra-db/src/dialer.rs"
  - "src/rs/vertebra-db/src/broker_capsule.rs"
  - "src/rs/vertebra-db/src/py_cursor.rs"
tests:
  - "src/rs/vertebra-db/tests/broker_engine_capsule_tests.rs"
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T02:42:00Z"
commit: 68691d16
last_verified_commit: 19dc7258
verification_evidence: "TLS/dialer/capsule/LRU/fetch cuts + 56 db tests"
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

# Cut vertebra-db connection, dialer, capsule, and cursor debt

## Objective & Scope Boundary

Apply concrete `equivalent` cuts and allocation removals across `vertebra-db/src/{connection.rs,dialer.rs,broker_capsule.rs,py_cursor.rs}` [^scout]. Ordered after `t13` so `py_cursor.rs` edits serialize cleanly after `t12` and `t13`.

Stay inside the `files:` list and the chapter keep list [^chapter-spec].

## Bounded Read Manifest

- `src/rs/vertebra-db/src/connection.rs:36,509-526,600-617,862-907,943-980`
- `src/rs/vertebra-db/src/dialer.rs:326,693-706,823-837,961-976,1293-1319`
- `src/rs/vertebra-db/src/broker_capsule.rs:1107-1119`
- `src/rs/vertebra-db/src/py_cursor.rs:33-41,174,186`

## Contracts & Edge Cases

- `connection.rs:36`: fix the stale `` `ring` `` doc comment to `aws-lc-rs`.
- `connection.rs:509-526,600-617,862-907,874-877,943-980`: drop dead `CaAndOptionalCnVerifier::expected_cn` and rename to `CaOnlyVerifier`; extract `connect_cloud_mtls` and `apply_client_identity`.
- `dialer.rs:326,693-706,823-837,961-976,1293-1319`: narrow `decode_alloydb_metadata_response_details` to private `fn`; replace `#[allow(clippy::too_many_arguments)]` on `sign_sigv4_presigned_token_rs` with `SigV4SignParams<'a>`; extract `parse_explicit_aws_region`; collapse the 3 Azure suffix loops into one table-driven loop.
- `broker_capsule.rs:1107-1119`: replace `slot.to_string()` with `std::fmt::Write::write!` directly into `out`.
- `py_cursor.rs:33-41,174,186`: add MRU fast-path check `if self.order.back().map(AsRef::as_ref) != Some(key)` with `.rposition(...)` in `PlanLruCache::get`; eliminate intermediate `Vec<Bound<'_, PyTuple>>` + `.clone()` in `BufferedCursorState::{fetchmany,fetchall}`.
- Keep all `unsafe` blocks, `// SAFETY:` comments, SHM layout asserts, and ring orderings unchanged.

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

- All listed cuts in `connection.rs`, `dialer.rs`, `broker_capsule.rs`, and `py_cursor.rs` compile and pass tests.
- No `unsafe` or `SAFETY` text changes.

Provenance: [^root-spec].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Parent cleanup specification and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-drivers.md` — Scout audit: Rust Driver Crates.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/spec.md` — Chapter contracts, keep list, and invariants.
