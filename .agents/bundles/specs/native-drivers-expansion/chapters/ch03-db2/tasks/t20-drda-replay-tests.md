---
type: Task
id: "ch03-db2:t20"
chapter_id: ch03-db2
title: "Add offline DRDA replay tests for streaming and GSSAPI"
description: "Use upstream replay helpers to stream more than 32 MiB through UpstreamRowStream into Arrow SHM and check GSSAPI fails before network I/O."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: integration_acceptance
depends_on:
  - "ch03-db2:t08"
  - "ch03-db2:t13"
read_set:
  - "src/rs/vertebra-db2/src/streaming.rs::UpstreamRowStream"
  - "src/rs/vertebra-db2/src/transport.rs::open_drda_connection"
files: []
tests:
  - src/rs/vertebra-db2/tests/drda_replay.rs
estimated_loc: 140
plan_revision: 4
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-05T19:45:00Z"
updated_at: "2026-12-06T03:45:00Z"
commit: null
sources:
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "Parent spec shared requirements and REQ-30 to REQ-34"
tags:
  - db2
  - rust
  - drda
  - tests
---

# Add offline DRDA replay tests for streaming and GSSAPI

## Objective & Scope Boundary

Add `src/rs/vertebra-db2/tests/drda_replay.rs` to satisfy the offline replay contract in REQ-34 [^root-spec]. Use the upstream loopback helpers `justybase_db2::replay::spawn_replay_server` and `connect_replay` (`src/replay.rs:303` and `:337`) [^crate-justybase-db2]. They serve the handshake plus `INTEGER` result blocks only, so these tests cover streaming and pre-I/O auth failure. TLS custom CA, LOB streaming, and interrupt coverage live in the live suite (`t27`).

## Bounded Read Manifest

- `streaming.rs::UpstreamRowStream` (`t13`)
- `transport.rs::open_drda_connection` (`t08`)

## Contracts & Edge Cases

- `justybase_db2::replay` is `#[doc(hidden)]` with no compatibility promise. The file's `//!` module doc states that the tests depend on the exact `=0.1.0-alpha.3` pin and must be revisited on any upgrade.
- Streaming test: `spawn_replay_server(ReplayFixture::Wide, rows, 32 * 1024)` with enough 10-column `INTEGER` rows to exceed `32 MiB` of Arrow payload (`40` bytes per row, about `950_000` rows). Wrap `session.query_stream(sql)` in `UpstreamRowStream`, loop `next_shm_batch(&mut stream, &schema, &mut builders, 65_536, &mut emitted)` dropping each `ShmArrowBatchPart` after reading its byte/row count (and also verify `stream_to_shm_region` on a multi-chunk stream), asserting the summed row count, total Arrow bytes above `32 * 1024 * 1024`, at most `65_536` rows per chunk, and that `ACTIVE_ARROW_SHM_REGIONS` stays bounded to at most one active segment at a time.
- GSSAPI test: bind a `127.0.0.1:0` listener, build a `Db2ClientConfig` pointing at it with a `Db2TokenSource::Provider` that returns empty bytes, call `open_drda_connection`, and assert `Db2Error` kind `Interface` with SQLSTATE `28000` and zero accepted sockets after a short wait.
- All listeners bind `127.0.0.1:0`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Stream above `32 MiB` | Replay `Wide` fixture | All rows arrive in bounded chunks; no `32 MiB` error. |
| GSSAPI fails before I/O | Empty provider token | Auth error; listener accepted nothing. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --test drda_replay --quiet
```

## Acceptance Criteria

- Both tests pass offline without Docker.
- The tests document their dependence on the hidden upstream replay module.

[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — Parent spec shared requirements and REQ-30 to REQ-34.
