---
type: Task
id: "ch02:t01"
chapter_id: ch02-arrow-stream-and-c-abi
title: "Define pure-Rust ArrowStreamSource, ArrowStreamBlockingReader, and dialect tags"
description: "Lift BoxFuture, CancelHandle, and TransportError out of the transport feature, define ArrowStreamSource and ArrowStreamBlockingReader in vertebra-db/src/arrow_stream.rs, and add DIALECT_TAG_DATABRICKS (13) and DIALECT_TAG_MONGODB (14) to vertebra-core."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch01:t02"
read_set:
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/connection.rs
  - crates/vertebra-db/src/arrow_ffi.rs
  - crates/vertebra-core/src/broker/mod.rs
  - crates/vertebra-core/tests/it/broker.rs
files:
  - crates/vertebra-db/Cargo.toml
  - crates/vertebra-db/src/lib.rs
  - crates/vertebra-db/src/cancel.rs
  - crates/vertebra-db/src/connection.rs
  - crates/vertebra-db/src/arrow_stream.rs
  - crates/vertebra-core/src/broker/mod.rs
tests:
  - crates/vertebra-db/src/arrow_stream.rs
  - crates/vertebra-core/src/broker/mod.rs
  - crates/vertebra-core/tests/it/broker.rs
estimated_loc: 340
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "ae0108a88"
last_verified_at: "2027-01-02T01:45:00Z"
last_verified_commit: "ae0108a88"
verification_evidence: "cargo check --no-default-features, cargo check --no-default-features --features arrow-ffi --lib, cargo test arrow_stream (3/3), cargo clippy -D warnings, cargo test vertebra-core broker (14/14)"
sources:
  - id: db-cargo
    resource: repo:crates/vertebra-db/Cargo.toml
    title: "vertebra-db feature definitions"
  - id: db-lib
    resource: repo:crates/vertebra-db/src/lib.rs
    title: "vertebra-db root module exports"
  - id: db-connection
    resource: repo:crates/vertebra-db/src/connection.rs::CancelHandle
    title: "Re-exported BoxFuture, CancelHandle, and TransportError definitions"
  - id: core-broker
    resource: repo:crates/vertebra-core/src/broker/mod.rs::DIALECT_TAG_BIGQUERY
    title: "Broker dialect tag constants"
  - id: core-broker-it
    resource: repo:crates/vertebra-core/tests/it/broker.rs
    title: "Broker dialect tag integration assertions"
tags:
  - arrow
  - streaming
  - cancel-handle
  - broker
  - vertebra-db
---

# `ch02:t01` — Pure-Rust `ArrowStreamSource`, `ArrowStreamBlockingReader` & Dialect Tags

## Objective & Scope Boundary

Create the engine-neutral pure-Rust `ArrowStreamSource` trait and blocking `RecordBatchReader` adapter in `vertebra-db` without pulling TLS or `pyo3` dependencies, and reserve broker dialect tags for Databricks (`13`) and MongoDB (`14`) in `vertebra-core`.

- **In scope**: Moving `BoxFuture`, `CancelHandle`, and `TransportError` into `crates/vertebra-db/src/cancel.rs` (re-exported identically from `connection.rs` and `lib.rs`); updating `arrow-ffi` feature in `crates/vertebra-db/Cargo.toml` to enable `runtime`, `dep:bytes`, and `dep:tokio` (`features = ["sync"]` while `dialer`, `transport`, and `pyo3` enable `tokio/net`, `tokio/time`, `tokio/io-util`, and `tokio/rt-multi-thread`); implementing `crates/vertebra-db/src/arrow_stream.rs`; adding `DIALECT_TAG_DATABRICKS = 13` and `DIALECT_TAG_MONGODB = 14` to `crates/vertebra-core/src/broker/mod.rs` and its tests.
- **Out of scope**: Arrow C Data Interface FFI functions (`ch02:t02`), per-driver `ArrowStreamSource` implementations (`ch02:t03`), and Python broker registration (`ch02:t04`).

## Bounded Read Manifest

- `crates/vertebra-db/Cargo.toml`[^db-cargo], `crates/vertebra-db/src/lib.rs`[^db-lib], `crates/vertebra-db/src/connection.rs`[^db-connection], `crates/vertebra-db/src/arrow_ffi.rs`.
- `crates/vertebra-core/src/broker/mod.rs`[^core-broker], `crates/vertebra-core/tests/it/broker.rs`[^core-broker-it].

## Symbol & Signature Contracts

### Lifted `cancel` Module (`crates/vertebra-db/src/cancel.rs`)
- Move `BoxFuture<'a, T>`, `CancelHandle`, and `TransportError` (with `is_transient` and `sqlstate`) verbatim out of `connection.rs` into unconditional `pub mod cancel;` (making `thiserror` non-optional in `crates/vertebra-db/Cargo.toml` or implementing `Display` + `Error`).
- Re-export `pub use crate::cancel::{BoxFuture, CancelHandle, TransportError};` in both `crates/vertebra-db/src/connection.rs` and `crates/vertebra-db/src/lib.rs`.
- In `crates/vertebra-db/Cargo.toml`, narrow the optional `tokio` dependency to `tokio = { workspace = true, optional = true, features = ["sync"] }`, update `arrow-ffi = ["runtime", "dep:arrow-array", "dep:arrow-buffer", "dep:arrow-data", "dep:arrow-ipc", "dep:arrow-schema", "dep:bytes", "dep:tokio"]` so `ChannelArrowStreamSource` compiles cleanly under `--no-default-features --features arrow-ffi --lib`, and enable `"tokio/net"`, `"tokio/time"`, `"tokio/io-util"`, and `"tokio/rt-multi-thread"` on `dialer`, `transport`, and `pyo3` as required by those features.

### `arrow_stream` Module (`crates/vertebra-db/src/arrow_stream.rs`, `#[cfg(feature = "arrow-ffi")]`)
- `ArrowStreamSource`: exact trait contract defined in [`spec.md`](../spec.md) §2.2 (`schema(&self) -> SchemaRef`, `poll_next_batch(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<RecordBatch, TransportError>>>`, default `cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> { None }`).
- `ArrowStreamSourceExt`: blanket extension providing `fn next_batch(&mut self) -> NextBatchFuture<'_, Self>` where `Self: Unpin + ?Sized` (no heap allocation per batch).
- `VecArrowStreamSource::new(schema: SchemaRef, batches: Vec<RecordBatch>)` and `with_cancel(cancel: Arc<dyn CancelHandle>)`.
- `ChannelArrowStreamSource::new(schema: SchemaRef, rx: tokio::sync::mpsc::Receiver<Result<RecordBatch, TransportError>>, cancel: Option<Arc<dyn CancelHandle>>)`.
- `ArrowStreamBlockingReader`:
  - `pub fn new(source: Box<dyn ArrowStreamSource>) -> Self`
  - `pub fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>>`
  - Implements `Iterator<Item = Result<RecordBatch, ArrowError>>` and `arrow_array::RecordBatchReader` by driving `next_batch()` through `crate::runtime::block_on_runtime`.

### Broker Dialect Tag Constants (`crates/vertebra-core/src/broker/mod.rs`)
- `pub const DIALECT_TAG_DATABRICKS: u16 = 13;`
- `pub const DIALECT_TAG_MONGODB: u16 = 14;`

## Edge Cases & Error Semantics

- **Lean `--no-default-features` Preservation**: `cargo check -p vertebra-db --no-default-features` must still compile without `arrow-*`, `tokio/rt`, `rustls`, or `pyo3`.
- **Nested Tokio Runtime Safety**: Calling `ArrowStreamBlockingReader::next()` from inside an active Tokio runtime (`current_thread` or `multi_thread`) must not panic or deadlock because `block_on_runtime` dispatches onto a scoped helper thread when `Handle::try_current().is_ok()`.
- **Cancellation & Early Drop**: Dropping `ChannelArrowStreamSource` closes the `mpsc::Receiver` immediately so upstream producer tasks observe send closure and abort work without unbounded buffering.
- **Error Fidelity**: `ArrowStreamBlockingReader` converts `TransportError` into `ArrowError::ExternalError(Box::new(err))` so callers can downcast back to `TransportError` (including `TransportError::Cancelled` / SQLSTATE `57014`).
- **Stream Exhaustion**: Once `poll_next_batch` returns `Poll::Ready(None)`, subsequent calls to `ArrowStreamBlockingReader::next()` continue returning `None` without re-polling the source.

## Public-Seam Test Blueprint

- `arrow_stream::tests::vec_and_channel_sources_stream_batches_and_preserve_schema` — multi-batch + empty-batch + zero-row streaming over both `VecArrowStreamSource` and bounded `ChannelArrowStreamSource`.
- `arrow_stream::tests::channel_source_backpressure_and_cancel_handle` — invokes `cancel_handle().cancel().await`, asserts `TransportError::Cancelled`, and verifies dropping consumer closes sender.
- `arrow_stream::tests::blocking_reader_works_outside_and_inside_tokio_runtime` — drives `ArrowStreamBlockingReader` on a plain thread, inside `current_thread`, and inside `multi_thread` Tokio runtimes; asserts `ArrowError::ExternalError` preserves `TransportError`.
- `broker::tests::dialect_tags_include_databricks_and_mongodb` and `crates/vertebra-core/tests/it/broker.rs` — assert `DIALECT_TAG_DATABRICKS == 13`, `DIALECT_TAG_MONGODB == 14`, and uniqueness across all dialect tags `< 32`.

## Verification

```bash
cargo check -p vertebra-db --no-default-features && cargo check -p vertebra-db --no-default-features --features arrow-ffi --lib && cargo test -p vertebra-db --no-default-features --features arrow-ffi arrow_stream --quiet && cargo test -p vertebra-core --test it broker --quiet
```

## Acceptance Criteria

- `BoxFuture`, `CancelHandle`, and `TransportError` compile unconditionally in `vertebra-db` while preserving `vertebra_db::connection::{BoxFuture, CancelHandle, TransportError}` re-exports.
- `ArrowStreamSource`, `ArrowStreamSourceExt`, `VecArrowStreamSource`, `ChannelArrowStreamSource`, and `ArrowStreamBlockingReader` pass all unit tests under `--no-default-features --features arrow-ffi` with zero `pyo3`.
- `DIALECT_TAG_DATABRICKS = 13` and `DIALECT_TAG_MONGODB = 14` are exported and verified in `vertebra-core`.

## Notes & Discoveries

- Moving `BoxFuture`/`CancelHandle`/`TransportError` out of `#[cfg(feature = "transport")]` avoids forcing TLS (`rustls`, `rcgen`, `tokio-rustls`) onto embedded and cloud-HTTP drivers (`sqlite`, `duckdb`, `oracle`, `bigquery`, `databricks`, `spanner`, `mongodb`).
- `ArrowStreamSource` bounds `Send + Unpin` so `&mut dyn ArrowStreamSource` and `Box<dyn ArrowStreamSource>` support `ArrowStreamSourceExt::next_batch` and `collect_stream_to_ipc_bytes` without `unsafe` pinning. `rustc-hash` in `crates/vertebra-db/Cargo.toml` is gated on `broker` and `pyo3` so `--no-default-features` and `--features arrow-ffi` emit zero unused-dependency warnings.

[^db-cargo]: `crates/vertebra-db/Cargo.toml` — `vertebra-db` feature definitions.
[^db-lib]: `crates/vertebra-db/src/lib.rs` — `vertebra-db` root module exports.
[^db-connection]: `crates/vertebra-db/src/connection.rs::CancelHandle` — Re-exported `BoxFuture`, `CancelHandle`, and `TransportError` definitions.
[^core-broker]: `crates/vertebra-core/src/broker/mod.rs::DIALECT_TAG_BIGQUERY` — Broker dialect tag constants.
[^core-broker-it]: `crates/vertebra-core/tests/it/broker.rs` — Broker dialect tag integration assertions.
