---
type: Task
id: "ch03-db2:t13"
chapter_id: ch03-db2
title: "Implement streaming Arrow and progressive LOB execution"
description: "Add UpstreamRowStream over Db2RowReader, Arrow SHM statement entry points, and a channel-backed progressive LOB producer."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch03-db2:t06"
  - "ch03-db2:t12"
read_set:
  - "src/rs/vertebra-db2/src/arrow_export.rs::Db2RowStream"
  - "src/rs/vertebra-db2/src/runner.rs::validate_and_plan"
files:
  - src/rs/vertebra-db2/src/streaming.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 270
plan_revision: 3
plan_commit: ca4b96e4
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
updated_at: "2026-12-05T23:30:00Z"
commit: null
sources:
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Companion wheel boundaries and ShmCapsule ownership"
  - id: crate-justybase-db2
    resource: https://crates.io/crates/justybase-db2/0.1.0-alpha.3
    title: "Pure-Rust DRDA client crate for IBM Db2 LUW"
tags:
  - db2
  - rust
  - streaming
  - lob
---

# Implement streaming Arrow and progressive LOB execution

## Objective & Scope Boundary

Implement `src/rs/vertebra-db2/src/streaming.rs` and add `pub mod streaming;` to `src/lib.rs`. Connect upstream `Db2RowReader` to the async `Db2RowStream` trait (`t06`) and stream LOBs through a bounded channel [^crate-justybase-db2].

## Bounded Read Manifest

- `arrow_export.rs::Db2RowStream` (`t06`)
- `runner.rs::validate_and_plan` and `runner.rs::with_timeout` (`t12`)

## Symbol & Signature Contracts

```rust
pub struct UpstreamRowStream<'r, 's> { columns: Vec<Db2ColumnMeta>, reader: &'r mut justybase_db2::Db2RowReader<'s> }
impl Db2RowStream for UpstreamRowStream<'_, '_> { /* next_row awaits reader.next_ref() */ }

pub trait Db2LobChunkSource: Send {
    fn byte_length(&self) -> u64;
    fn is_binary(&self) -> bool;
    fn next_chunk(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>, Db2Error>> + Send;
}

pub struct Db2LobChannel { /* mpsc::Receiver<Result<Vec<u8>, Db2Error>>, byte_length, is_binary, oneshot::Receiver<Db2Connection> */ }
impl Db2LobChunkSource for Db2LobChannel { /* awaits rx.recv() */ }

pub async fn run_to_arrow_shm(conn: &mut Db2Connection, sql: &str, params: &[Db2Param], chunk_rows: usize) -> Result<ShmArrowBatchPart, Db2Error>;
pub async fn run_to_arrow_shm_batches(conn: &mut Db2Connection, sql: &str, params: &[Db2Param], chunk_rows: usize) -> Result<Vec<ShmArrowBatchPart>, Db2Error>;
pub async fn open_lob_stream(conn: Db2Connection, sql: &str, params: Vec<Db2Param>, column_index: usize) -> Result<Db2LobChannel, Db2Error>;
```

- `run_to_arrow_shm*` validate, open `query_stream*`, wrap the reader in `UpstreamRowStream`, await `stream_to_shm_region` or `stream_to_shm_batches`, then `reader.close().await`. All reads are awaited on the DB runtime; nothing nests `block_on`.
- `open_lob_stream` takes the connection by value and spawns one producer task on `db_runtime_handle()`. Inside one async block it opens the reader, awaits `reader.next()` for the first row, takes `Db2Value::Lob(lob)` at `column_index`, calls `reader.open_lob(&lob)`, and forwards each `next_chunk().await` over `mpsc::channel(4)`. After EOF it closes the LOB reader and row reader and sends the connection back on a oneshot. Upstream `Db2LobReader<'reader, 'session>` borrows both the row reader and the session, so the task owns the connection and no `unsafe` lifetime erasure is needed.
- `is_binary` is `lob.encoding == Db2LobEncoding::Binary`; `byte_length` is `lob.byte_length`. `Db2LobEncoding` is `#[non_exhaustive]`, so unknown encodings count as text.
- Dropping `Db2LobChannel` closes the receiver; the producer sees a send error, stops, and drops the connection with `broken = true`.

## Edge Cases & Error Semantics

- Empty result: `Db2Error::not_found`. `column_index >= columns.len()`: `Db2Error::programming`. A `NULL` or non-LOB cell: `Db2Error::data`.
- Zero-row Arrow results write a schema-only stream.
- A producer error is sent as the final channel item, then the task ends.

## Public-Seam Test Blueprint

- `test_lob_channel_yields_chunks_then_none` (in-memory sender).
- `test_lob_channel_error_item_surfaces_once`.
- `test_lob_channel_drop_stops_producer` (sender observes closed channel).
- `test_open_lob_stream_bounds_helpers` (pure checks for index, null, and non-LOB cells).

Upstream row streaming above `32 MiB` is covered by the replay test in `t20`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib streaming:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Arrow and LOB paths read rows only through awaited `Db2RowReader` calls.
- LOB streaming owns the connection in one task and returns it after EOF.

[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Companion wheel boundaries and ShmCapsule ownership.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
