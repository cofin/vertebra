---
type: Task
id: "ch06:t55"
chapter_id: ch06-monolith-rewrites
title: "Extract vertebra-postgres/src/replication/preflight.rs, rebuild _postgres, and run postgres-test"
description: "Extract SQL catalog preflight, publication type preloading, publication fingerprinting, IDENTIFY_SYSTEM, and identifier quoting into replication/preflight.rs, then rebuild _postgres and verify stubtest."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t40"
  - "ch06:t54"
read_set:
  - "src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection"
  - "src/rs/vertebra-postgres/src/replication/mod.rs::VerifiedConnectFailure"
files:
  - src/rs/vertebra-postgres/src/replication/mod.rs
  - src/rs/vertebra-postgres/src/replication/preflight.rs
tests:
  - src/rs/vertebra-postgres/src/replication/tests.rs
estimated_loc: 210
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: pg-replication
    resource: "repo:src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection"
    title: "PostgreSQL replication catalog preflight, type preloading, and fingerprinting"
tags:
  - refactoring
  - rust
  - postgres
  - modularity
---

# Task ch06:t55 — Extract vertebra-postgres/src/replication/preflight.rs, rebuild _postgres, and run postgres-test

## Objective & Scope Boundary

Complete the `src/rs/vertebra-postgres/src/replication/` decomposition by moving catalog preflight SQL, publication OID type preloading, SHA-256 publication fingerprinting, `IDENTIFY_SYSTEM`, and identifier quoting out of `replication/mod.rs` into `replication/preflight.rs`, leaving `PostgresReplicationConnection`, LSN formatting/parsing, and `COPY_BOTH` connection lifecycle in `replication/mod.rs`[^pg-replication]. Rebuild `_postgres` and verify `make postgres-test` (Rust tests + `_postgres` stubtest).

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection` — connection lifecycle, `CopyBothShutdownOutcome`, `drain_copy_both_shutdown`, `enter_copy_both`, `drain_after_start_error`, `close_connection_*`, `discard_raw_connection`.
- `src/rs/vertebra-postgres/src/replication/mod.rs::VerifiedConnectFailure` — SQL constants, `VerifiedPreflight`, `SystemIdentification`, `VerifiedConnectFailure`, `ensure_session_capable_pooler`, `validate_replication_identifier`, quoting helpers, `build_start_replication_command`, `run_*_preflight`, `inspect_slot_and_publication*`, `preload_publication_types`, `ingest_preloaded_type_rows`, `validate_start_lsn_floor`, `parse_server_version_num`, `hash_publication_rows`, `run_identify_system`, `verify_system_database`, `build_verified_identity`.

## Contracts & Edge Cases

- `src/rs/vertebra-postgres/src/replication/preflight.rs`:
  - Own all preflight SQL constants, `FINGERPRINT_DOMAIN`, `MAX_PRELOAD_*`, `VerifiedPreflight`, `SystemIdentification`, `pub(super) enum VerifiedConnectFailure`, `pub(super) fn ensure_session_capable_pooler`, `pub(super) fn validate_replication_identifier`, identifier quoting, `build_start_replication_command`, catalog/connect preflight functions, publication type preloading, LSN floor validation, server version parsing, publication fingerprinting, and `IDENTIFY_SYSTEM` verification.
- `src/rs/vertebra-postgres/src/replication/mod.rs`:
  - Declare `mod preflight;` and import those three items with plain private `use preflight::{VerifiedConnectFailure, ensure_session_capable_pooler, validate_replication_identifier};` (do NOT write `pub(super) use`, which triggers E0365 on `pub(super)` child items and widens crate visibility); sibling child modules `supervisor.rs` and `tests.rs` already resolve private bindings in `replication/mod.rs` via `super::` with zero edits.
  - Keep `MAX_REPLICATION_IDENTIFIER_BYTES`, `VerifiedReplicationIdentity`, `format_pg_lsn`, `parse_pg_lsn`, `parse_lsn_half`, `PostgresReplicationConnection`, `CopyBothShutdownOutcome`, `drain_copy_both_shutdown`, `enter_copy_both`, `drain_after_start_error`, and connection close/discard helpers.
- Rebuild `_postgres` via `make dev-ext EXT=postgres` and verify Rust tests plus `mypy.stubtest vertebra._postgres`.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Full `vertebra-postgres` tests and stubtest | Run `make dev-ext EXT=postgres` and `make postgres-test` | All Rust unit tests and `_postgres` stubtest pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-postgres --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-postgres/src/replication/mod.rs src/rs/vertebra-postgres/src/replication/preflight.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-postgres --all-targets -- -D warnings
make dev-ext EXT=postgres
make postgres-test
```

## Acceptance Criteria

- `vertebra-postgres/src/replication/` contains `mod.rs`, `feedback.rs`, `pgoutput.rs`, `stream.rs`, `supervisor.rs`, `py_bridge.rs`, `preflight.rs`, and `tests.rs`.
- `make dev-ext EXT=postgres`, `cargo clippy`, and `make postgres-test` pass with zero errors.
