---
type: Task
id: "ch03-db2:t13"
chapter_id: ch03-db2
title: "Implement streaming Arrow and progressive LOB execution"
description: "Add UpstreamRowStream feeding borrowed next_ref() rows directly into Arrow ArrayBuilders, lazy single-batch Arrow SHM streaming, and pool-safe progressive LOB channels."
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
  - "src/rs/vertebra-db2/src/pool.rs::PooledDb2Connection"
files:
  - src/rs/vertebra-db2/src/streaming.rs
  - src/rs/vertebra-db2/src/lib.rs
tests: []
estimated_loc: 280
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

Implement `src/rs/vertebra-db2/src/streaming.rs` and add `pub mod streaming;` to `src/lib.rs`. Connect upstream `Db2RowReader::next_ref()` directly to `t06`'s reusable Arrow `ArrayBuilder`s (zero `Vec<Db2CellValue>` row copies), stream Arrow batches lazily one `/dev/shm` region at a time under producer-owned `ShmCapsule` boundaries [^adr-004], and stream LOBs through a bounded channel that returns pool slots cleanly on early drop [^crate-justybase-db2].

## Bounded Read Manifest

- `arrow_export.rs::Db2RowStream`, `append_upstream_value`, `stream_to_shm_region`, and `next_shm_batch` (`t06`)
- `runner.rs::validate_and_plan` and `runner.rs::with_timeout` (`t12`)
- `pool.rs::PooledDb2Connection` (`t10`)

## Symbol & Signature Contracts

```rust
pub enum Db2OwnedConn {
    Direct(Db2Connection),
    Pooled(PooledDb2Connection),
}

pub struct UpstreamRowStream<'r, 's> {
    columns: Vec<Db2ColumnMeta>,
    reader: &'r mut justybase_db2::Db2RowReader<'s>,
}
impl Db2RowStream for UpstreamRowStream<'_, '_> {
    /* next_into_builders awaits reader.next_ref() and calls append_upstream_value directly */
}

pub struct Db2ArrowBatchChannel {
    /* mpsc::Receiver<Result<ShmArrowBatchPart, Db2Error>>, oneshot::Receiver<Db2OwnedConn> */
}

impl Db2ArrowBatchChannel {
    pub async fn next_batch(&mut self) -> Result<Option<ShmArrowBatchPart>, Db2Error>;
    pub fn close(&mut self) -> Option<Db2OwnedConn>;
}

pub trait Db2LobChunkSource: Send {
    fn byte_length(&self) -> u64;
    fn is_binary(&self) -> bool;
    fn next_chunk(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>, Db2Error>> + Send;
}

pub struct Db2LobChannel {
    /* mpsc::Receiver<Result<Vec<u8>, Db2Error>>, byte_length, is_binary, oneshot::Receiver<Db2OwnedConn> */
}
impl Db2LobChunkSource for Db2LobChannel { /* awaits rx.recv() */ }

pub async fn run_to_arrow_shm(
    conn: &mut Db2Connection,
    sql: &str,
    params: &[Db2Param],
    chunk_rows: usize,
) -> Result<ShmArrowBatchPart, Db2Error>;
pub async fn open_arrow_batch_stream(
    conn: Db2OwnedConn,
    sql: String,
    params: Vec<Db2Param>,
    chunk_rows: usize,
) -> Result<Db2ArrowBatchChannel, Db2Error>;
pub async fn open_lob_stream(
    conn: Db2OwnedConn,
    sql: String,
    params: Vec<Db2Param>,
    column_index: usize,
) -> Result<Db2LobChannel, Db2Error>;
```

- `UpstreamRowStream::next_into_builders` awaits `self.reader.next_ref().await`, validates column count, and feeds each borrowed `Db2ValueRef<'_>` directly into `append_upstream_value` with zero `Vec<Db2CellValue>` row allocations.
- `run_to_arrow_shm` validates, opens `query_stream*`, wraps the reader in `UpstreamRowStream`, awaits `stream_to_shm_region` (one single `ShmArrowStreamWriter` region), and calls `reader.close().await`. Nothing nests `block_on`.
- `open_arrow_batch_stream` takes `Db2OwnedConn` by value and spawns one producer task on `db_runtime_handle()` with a bounded `mpsc::channel(1)`. It creates reusable `new_column_builders` once, drives `next_shm_batch` one chunk at a time, and sends each `ShmArrowBatchPart` only when the receiver has room—never pre-allocating a `Vec<ShmArrowBatchPart>` of simultaneous `/dev/shm` mappings. On EOF it closes the reader and returns `Db2OwnedConn` on the oneshot.
- `open_lob_stream` takes `Db2OwnedConn` by value and spawns one producer task on `db_runtime_handle()`. Inside one async block it opens the reader, awaits `reader.next()` for the first row, takes `Db2Value::Lob(lob)` at `column_index`, calls `reader.open_lob(&lob)`, and forwards each `next_chunk().await` over `mpsc::channel(4)`. After EOF it closes the LOB reader and row reader and returns `Db2OwnedConn` on the oneshot. Because the task owns `Db2OwnedConn`, no `unsafe` lifetime erasure is needed.
- `is_binary` is `lob.encoding == Db2LobEncoding::Binary`; `byte_length` is `lob.byte_length`. `Db2LobEncoding` is `#[non_exhaustive]`, so unknown encodings count as text.
- **Early drop pool-slot cleanup:** Dropping `Db2LobChannel` or `Db2ArrowBatchChannel` before EOF closes the `mpsc::Receiver`; the producer observes `send().await.is_err()`, stops immediately, closes the reader best-effort, marks the connection `broken = true`, and drops `Db2OwnedConn`. For `Db2OwnedConn::Pooled(pooled)`, dropping `PooledDb2Connection` with `broken = true` immediately releases the pool slot in `Db2PoolCore` so `borrowed_size` returns to `0` with zero slot leaks.

## Edge Cases & Error Semantics

- Empty LOB result: `Db2Error::not_found`; `column_index >= columns.len()`: `Db2Error::programming`; a `NULL` or non-LOB cell: `Db2Error::data`.
- Zero-row Arrow results write one schema-only stream.
- A producer error is sent as the final channel item, then the producer returns or drops `Db2OwnedConn` cleanly.
- If the receiver drops while a `ShmArrowBatchPart` is buffered in the channel, dropping the channel unlinks the unused `ShmRegion` automatically.

## Public-Seam Test Blueprint

- `test_lob_channel_yields_chunks_then_none` (in-memory sender).
- `test_lob_channel_error_item_surfaces_once`.
- `test_lob_channel_early_drop_stops_producer_and_returns_pool_slot` (verifies `Db2PoolCore::metrics().borrowed_size == 0` after dropping `Db2LobChannel` mid-stream).
- `test_arrow_batch_channel_yields_single_region_at_a_time_and_returns_pool_slot_on_early_drop`.
- `test_open_lob_stream_bounds_helpers` (pure checks for index, null, and non-LOB cells).

Upstream row streaming above `32 MiB` is covered by the replay test in `t20`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db2 --lib streaming:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-db2 --quiet -- -D warnings
```

## Acceptance Criteria

- Arrow streaming reads `reader.next_ref()` directly into reusable columnar `ArrayBuilder`s without `Vec<Db2CellValue>` row allocations and never pre-allocates `Vec<ShmArrowBatchPart>`.
- Early drop of `Db2LobChannel` or `Db2ArrowBatchChannel` stops the producer task and returns pooled connections cleanly without leaking pool slots.

## Notes & Discoveries

- `Db2OwnedConn` carries either a standalone `Db2Connection` (returned to `SharedConnection` on EOF/close) or a `PooledDb2Connection` (returned to `Db2PoolCore` on EOF or discarded cleanly on early drop).

[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Companion wheel boundaries and ShmCapsule ownership.
[^crate-justybase-db2]: https://crates.io/crates/justybase-db2/0.1.0-alpha.3 — Pure-Rust DRDA client crate for IBM Db2 LUW.
