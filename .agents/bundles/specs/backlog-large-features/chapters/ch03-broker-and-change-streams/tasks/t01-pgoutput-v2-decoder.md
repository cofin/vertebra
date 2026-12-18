---
type: Task
id: "ch03:t01"
chapter_id: ch03-broker-and-change-streams
title: "Decode pgoutput v2 streaming frames and bounded streaming state (#400)"
description: "Extend PgOutputDecoder, PgOutputFrame, and ReplicationRecord to decode pgoutput v2 StreamStart, StreamStop, StreamCommit, StreamAbort, and in-stream xid-prefixed records with bounded active stream tracking."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-postgres/src/replication/pgoutput.rs:50-235"
  - "src/rs/vertebra-postgres/src/replication/pgoutput.rs:399-645"
  - "src/rs/vertebra-postgres/src/replication/pgoutput.rs:644-865"
  - "src/rs/vertebra-postgres/src/replication/pgoutput.rs:1205-1336"
  - "src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs:1-80"
files:
  - src/rs/vertebra-postgres/src/replication/pgoutput.rs
tests:
  - src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs
estimated_loc: 230
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: deeff846a
sources:
  - id: pg-pgoutput
    resource: "repo:src/rs/vertebra-postgres/src/replication/pgoutput.rs::PgOutputDecoder"
    title: "PostgreSQL pgoutput logical replication decoder"
tags:
  - postgres
  - pgoutput
  - replication
  - issue-400
completed_at: 2026-12-17T19:34:53Z
blocked_reason: null
---

# Task ch03:t01 — Decode pgoutput v2 streaming frames and bounded streaming state (#400)

## Objective & Scope Boundary

Add `pgoutput` protocol version `2` wire decoding and bounded streaming transaction state to `PgOutputDecoder` [^pg-pgoutput] for GitHub issue `#400`. Keep protocol version `1` as the default so all existing `PgOutputDecoder::new` and `PgOutputDecoder::default` callers behave identically unless `proto_version = 2` is configured.

## Bounded Read Manifest

- `src/rs/vertebra-postgres/src/replication/pgoutput.rs:50-235` (`PgOutputFrame`, `ActiveLogicalTx`, `ReplicationRecord`, `commit_end_lsn`)
- `src/rs/vertebra-postgres/src/replication/pgoutput.rs:399-645` (`PgOutputDecoder`, `decode_next_frame_inner`, `next_record`)
- `src/rs/vertebra-postgres/src/replication/pgoutput.rs:644-865` (`record_from_frame`, `reset_on_disconnect`, `finish_clean_eof`)
- `src/rs/vertebra-postgres/src/replication/pgoutput.rs:1205-1336` (`parse_change_frame`)
- `src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs:1-80` (test module harness)

## Symbol & Signature Contracts

1. **Constants & State Types (`pgoutput.rs`)**:
   - Export `pub const DEFAULT_MAX_STREAMING_TXS: usize = 1024;`.
   - Add `ActiveStreamingTx { pub xid: u32, pub next_ordinal: u64, pub origin_name: Option<String>, pub origin_lsn: Option<u64> }`.
   - Add `PgOutputFrame` variants:
     - `StreamStart { xid: u32, first_segment: bool }` (`'S'`, `Int32 xid`, `Int8 first_segment` where `1 => true, 0 => false`; reject other values as protocol error)
     - `StreamStop` (`'E'`, zero payload bytes)
     - `StreamCommit { xid: u32, flags: u8, commit_lsn: u64, commit_end_lsn: u64, commit_time_pg_us: i64 }` (`'c'`, `Int32 xid`, `Int8 flags == 0`, `Int64 commit_lsn`, `Int64 commit_end_lsn`, `Int64 commit_time_pg_us`)
     - `StreamAbort { xid: u32, subxact_xid: u32 }` (`'A'`, `Int32 xid`, `Int32 subxact_xid`)
   - Add matching `ReplicationRecord` variants: `StreamStart { xid: u32, first_segment: bool }`, `StreamStop { xid: u32 }`, `StreamCommit { dedup: ReplicationDedupKey, xid: u32, flags: u8, commit_lsn: u64, commit_end_lsn: u64, commit_time_pg_us: i64, origin_name: Option<String>, origin_lsn: Option<u64> }`, and `StreamAbort { xid: u32, subxact_xid: u32 }`.
   - Update `ReplicationRecord::commit_end_lsn()` to return `Some(*commit_end_lsn)` for both `Self::Commit` and `Self::StreamCommit`, and update `ReplicationRecord::approx_bytes()` for the new variants.
2. **`PgOutputDecoder` Constructors & Wire Decoding**:
   - Add `proto_version: u8`, `streaming_xid: Option<u32>`, `streaming_txs: HashMap<u32, ActiveStreamingTx>`, and `max_streaming_txs: usize` fields to `PgOutputDecoder`.
   - Keep `PgOutputDecoder::new` and `with_type_identities` defaulting to `proto_version: 1, max_streaming_txs: DEFAULT_MAX_STREAMING_TXS`.
   - Add `pub fn with_protocol_version(max_relations: usize, max_record_bytes: usize, type_identities: HashMap<u32, (String, String)>, proto_version: u8) -> Result<Self, PostgresError>` (rejecting `proto_version` outside `1..=2` with `PostgresError::Interface`).
   - In `decode_next_frame_inner`:
     - When `self.streaming_xid.is_some()` and `tag` is `b'R' | b'Y' | b'I' | b'U' | b'D' | b'T' | b'M'`, read the leading `Int32` (`u32`) `frame_xid` before the v1 body and verify `frame_xid == active_stream_xid` (note: non-transactional `'M'` outside a streaming block has no `xid` prefix).
     - Parse `b'S'`, `b'E'`, `b'c'`, `b'A'` only when `self.proto_version >= 2`; reject them under `proto_version == 1` with `PostgresError::Protocol("unsupported or unnegotiated pgoutput v1 message tag ...")`.
   - In `record_from_frame`:
     - Enforce `StreamStart` requires `self.active_tx.is_none()` and `self.streaming_xid.is_none()`, sets `self.streaming_xid = Some(xid)`, and inserts `ActiveStreamingTx` into `self.streaming_txs` when absent (rejecting if `streaming_txs.len() >= max_streaming_txs`).
     - Route DML (`Insert`, `Update`, `Delete`, `Truncate`, transactional `Message`, and `Origin`) inside `self.streaming_xid` through `self.streaming_txs.get_mut(&stream_xid)` using `begin_final_lsn: 0` in `ReplicationDedupKey`.
     - `StreamStop` clears `self.streaming_xid` and emits `ReplicationRecord::StreamStop { xid }`.
     - `StreamCommit` removes `xid` from `self.streaming_txs` and emits `ReplicationRecord::StreamCommit`.
     - `StreamAbort` removes `xid` from `self.streaming_txs` when `subxact_xid == xid` and emits `ReplicationRecord::StreamAbort`.
   - Clear `streaming_xid` and `streaming_txs` in `reset_on_disconnect()` and reject non-empty `streaming_xid` or `streaming_txs` in `finish_clean_eof()`.

## Edge Cases & Error Semantics

- **Interleaved Streaming Transactions**: Transaction `xid=10` emits `StreamStart -> Insert -> StreamStop`, then `xid=11` emits `StreamStart -> Insert -> StreamStop`, then `xid=10` emits `StreamStart(first_segment=false) -> Insert -> StreamStop -> StreamCommit`, and `xid=11` emits `StreamAbort(11, 11)`. Both must track independent `next_ordinal` counters, and `xid=11` must be removed from `streaming_txs` immediately on `StreamAbort`.
- **Subtransaction Abort vs Top-Level Abort**: When `StreamAbort { xid: 10, subxact_xid: 12 }` (`subxact_xid != xid`) arrives, keep `xid=10` in `streaming_txs` so its subsequent `StreamCommit` succeeds.
- **Incomplete Frames**: Truncated `'S'`, `'c'`, `'A'`, or in-stream `'I'`/`'R'` frames return `Ok(None)` without mutating `streaming_xid` or `streaming_txs`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-postgres/tests/postgres_pgoutput_tests.rs`**:
  - Decode v2 `StreamStart` (`first_segment=true` and `false`), in-stream `'R'`/`'Y'`/`'I'`/`'U'`/`'D'`/`'T'`/`'M'` with `xid` prefix, `StreamStop`, `StreamCommit`, and `StreamAbort` (subxact vs top-level) across chunked byte pushes.
  - Verify `proto_version == 1` rejects `'S'`/`'E'`/`'c'`/`'A'`, mismatched in-stream `xid` fails with `PostgresError::Protocol`, `max_streaming_txs` overflow fails cleanly, and `StreamAbort` frees capacity.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-postgres --test postgres_pgoutput_tests
```

## Acceptance Criteria

- `PgOutputDecoder` decodes all `pgoutput` v2 streaming frames (`'S'`, `'E'`, `'c'`, `'A'`) and in-stream `xid` prefixes while preserving v1 rejection and compatibility.
- `postgres_pgoutput_tests` passes with zero errors.

## Notes & Discoveries

- PostgreSQL protocol v2 writes `Int32(xid)` immediately after the 1-byte tag on `'R'`, `'Y'`, `'I'`, `'U'`, `'D'`, `'T'`, and transactional `'M'` only while inside an active `StreamStart..StreamStop` block.
- Contract gap: `ch03:t01` requires adding `StreamStart`, `StreamStop`, `StreamCommit`, and `StreamAbort` variants to `ReplicationRecord` in `src/rs/vertebra-postgres/src/replication/pgoutput.rs`, but `src/rs/vertebra-postgres/src/replication/py_bridge.rs:165-291` performs an exhaustive `match record` over `ReplicationRecord` and is owned by `ch03:t03` rather than `ch03:t01`. Without updating `py_bridge.rs`, `vertebra-postgres` cannot compile `postgres_pgoutput_tests`.
