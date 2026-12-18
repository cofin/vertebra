---
type: Task
id: "ch03:t02"
chapter_id: ch03-broker-and-change-streams
title: "Negotiate proto_version '2' and streaming 'on' in START_REPLICATION and ReplicationSession (#400)"
description: "Add ReplicationProtocolOptions, negotiate proto_version '2' and streaming 'on' in preflight.rs and mod.rs, and thread proto_version into ReplicationSession and StreamCommit feedback."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on:
  - "ch03:t01"
read_set:
  - "src/rs/vertebra-postgres/src/replication/preflight.rs:150-170"
  - "src/rs/vertebra-postgres/src/replication/mod.rs:110-296"
  - "src/rs/vertebra-postgres/src/replication/stream.rs:88-190"
  - "src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs:1215-1325"
files:
  - src/rs/vertebra-postgres/src/replication/preflight.rs
  - src/rs/vertebra-postgres/src/replication/mod.rs
  - src/rs/vertebra-postgres/src/replication/stream.rs
tests:
  - src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs
estimated_loc: 170
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: pg-preflight
    resource: "repo:src/rs/vertebra-postgres/src/replication/preflight.rs::build_start_replication_command"
    title: "START_REPLICATION option builder"
  - id: pg-repl-mod
    resource: "repo:src/rs/vertebra-postgres/src/replication/mod.rs::PostgresReplicationConnection"
    title: "CopyBoth replication connection handshake"
  - id: pg-stream
    resource: "repo:src/rs/vertebra-postgres/src/replication/stream.rs::ReplicationSession"
    title: "Background reader/writer replication session"
tags:
  - postgres
  - pgoutput
  - replication
  - issue-400
completed_at: 2026-12-17T19:34:31Z
blocked_reason: null
---

# Task ch03:t02 — Negotiate proto_version '2' and streaming 'on' in START_REPLICATION and ReplicationSession (#400)

## Objective & Scope Boundary

Add `ReplicationProtocolOptions` (`proto_version`, `streaming`) to `preflight.rs` [^pg-preflight], `mod.rs` [^pg-repl-mod], and `stream.rs` [^pg-stream] for GitHub issue `#400`. Keep `connect_logical` and `build_start_replication_command` defaulting to `proto_version = 1, streaming = false` so existing wire assertions remain intact.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/replication/preflight.rs:150-170` (`build_start_replication_command`)
- `src/rs/vertebra-postgres/src/replication/mod.rs:110-296` (`PostgresReplicationConnection::connect_logical`, `connect_logical_verified_outcome`)
- `src/rs/vertebra-postgres/src/replication/stream.rs:88-190` (`into_stream` constructing `PgOutputDecoder`)
- `src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs:1215-1325` (`START_REPLICATION` command assertions)

## Symbol & Signature Contracts

1. **`src/rs/vertebra-postgres/src/replication/mod.rs`**:
   - Define `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub struct ReplicationProtocolOptions { pub proto_version: u8, pub streaming: bool }` with `Default` returning `{ proto_version: 1, streaming: false }` and `pub fn validate(self) -> Result<Self, PostgresError>` rejecting `proto_version` outside `1..=2` or `streaming && proto_version == 1` with `PostgresError::Interface`.
   - Store `protocol_options: ReplicationProtocolOptions` on `PostgresReplicationConnection`.
   - Add `pub async fn connect_logical_with_options(config: &PostgresConfig, slot: &str, publication: &str, start_lsn: Option<u64>, options: ReplicationProtocolOptions) -> Result<Self, PostgresError>` and `pub(super) async fn connect_logical_verified_outcome_with_options(..., options: ReplicationProtocolOptions) -> Result<Self, VerifiedConnectFailure>`.
   - Delegate `connect_logical` and `connect_logical_verified_outcome` to `*_with_options` with `ReplicationProtocolOptions::default()`.
2. **`src/rs/vertebra-postgres/src/replication/preflight.rs`**:
   - Add `pub(super) fn build_start_replication_command_with_options(slot: &str, publication: &str, start_lsn: Option<u64>, options: super::ReplicationProtocolOptions) -> String`.
   - Format `proto_version '{version}'` and `streaming '{on|false}'` (`'on'` when `options.streaming` is `true`, `'false'` when `false`). Keep `build_start_replication_command` delegating with `Default::default()`.
3. **`src/rs/vertebra-postgres/src/replication/stream.rs`**:
   - In `PostgresReplicationConnection::into_stream`, construct `PgOutputDecoder::with_protocol_version(DEFAULT_MAX_RELATIONS, DEFAULT_MAX_RECORD_BYTES, type_identities, protocol_options.proto_version)?`.
   - Verify `record.commit_end_lsn()` in `ReplicationDelivery::publish` and `run_reader` records `StreamCommit` LSNs identically to `Commit`.

## Edge Cases & Error Semantics

- **Invalid Option Combinations**: Calling `connect_logical_with_options` with `proto_version = 1, streaming = true` or `proto_version = 0` or `3` must fail before opening any TCP connection (`PostgresError::Interface`).
- **StreamCommit Acknowledgement**: `ReplicationSession::acknowledge(commit_end_lsn)` must accept LSNs published by `ReplicationRecord::StreamCommit`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-postgres/tests/postgres_replication_wire_tests.rs`**:
  - Verify `build_start_replication_command_with_options` emits `proto_version '2'` and `streaming 'on'` when enabled, and preserves `proto_version '1'` / `streaming 'false'` for default calls.
  - Drive a loopback `CopyBoth` server sending `StreamStart`, streamed `Insert`, `StreamStop`, `StreamCommit`, and `StreamAbort` over `PostgresReplicationConnection::connect_logical_with_options` -> `into_stream`, verifying `acknowledge(commit_end_lsn)` advances standby status feedback.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_replication_wire_tests
```

## Acceptance Criteria

- `START_REPLICATION` negotiates `proto_version '2'` and `streaming 'on'` when configured and preserves v1 defaults.
- `postgres_replication_wire_tests` passes with zero errors.

## Notes & Discoveries

- Keeping `ReplicationProtocolOptions::default()` on v1 preserves all existing `postgres_replication_wire_tests` assertions unchanged.
