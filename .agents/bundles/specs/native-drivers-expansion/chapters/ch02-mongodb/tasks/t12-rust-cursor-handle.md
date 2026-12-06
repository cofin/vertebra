---
type: Task
id: "ch02-mongodb:t12"
chapter_id: ch02-mongodb
title: "Implement MongoCursorHandle over raw BSON cursors"
description: "Create src/rs/vertebra-mongodb/src/cursor.rs wrapping mongodb::Cursor<RawDocumentBuf> with typed, raw, batch, streaming Arrow ShmArrowStreamWriter export, and idempotent close."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t11"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
files:
  - src/rs/vertebra-mongodb/src/cursor.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/cursor.rs
estimated_loc: 230
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-06T03:45:00Z"
sources:
  - id: db-py-async
    resource: src/rs/vertebra-db/src/py_async.rs
    title: "Shared Tokio runtime exports"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "PA-22 mutex poison recovery policy"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "mongodb::Cursor advance and current"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "bson::RawDocumentBuf"
tags:
  - rust
  - mongodb
  - async
  - cursor
---

# t12 — Implement `MongoCursorHandle` over raw BSON cursors

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/cursor.rs` and add `pub mod cursor;` to `lib.rs`. `MongoCursorHandle` is the single cursor state shared by typed and raw PyO3 cursors (`t14`, `t15`) and returned by `MongoEngine` (`t13`).

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:15-24` — Shared Tokio runtime handle exports [^db-py-async].

## Symbol & Signature Contracts

```rust
pub struct MongoCursorHandle {
    /* tokio::sync::Mutex<Option<mongodb::Cursor<bson::RawDocumentBuf>>>, closed: AtomicBool, projection: Option<bson::Document> */
}
```

- `pub(crate) fn from_cursor(cursor: mongodb::Cursor<RawDocumentBuf>, projection: Option<bson::Document>) -> Self`
- `pub(crate) fn new_closed(projection: Option<bson::Document>) -> Self` — handle with no cursor, already closed; `t13` and `t14` tests use it.
- `pub fn is_closed(&self) -> bool`
- `pub fn projection(&self) -> Option<&bson::Document>`
- `pub async fn next_raw_doc(&self) -> Result<Option<Vec<u8>>, MongoError>` (uses `advance().await` plus `current().as_bytes().to_vec()`, no `Document` decode) [^crate-mongodb] [^crate-bson].
- `pub async fn next_raw_batch(&self, max_docs: Option<usize>) -> Result<Vec<Vec<u8>>, MongoError>`
- `pub async fn next_doc(&self) -> Result<Option<bson::Document>, MongoError>`
- `pub async fn next_batch(&self, max_docs: Option<usize>) -> Result<Vec<bson::Document>, MongoError>`
- `pub async fn drain_all_raw(&self) -> Result<Vec<Vec<u8>>, MongoError>`
- `pub async fn drain_all_docs(&self) -> Result<Vec<bson::Document>, MongoError>`
- `pub async fn to_shm_arrow(&self, schema: Option<&[(String, String)]>) -> Result<ShmArrowBatchPart, MongoError>` — streams `Cursor<RawDocumentBuf>` directly into `StreamingArrowExporter` (`ShmArrowStreamWriter`) extracting only projected fields via `RawDocument::get` instead of calling `drain_all_docs()`. When `schema` is `Some`, streams every document immediately via `cursor.advance().await?` -> `exporter.push_raw_document(cursor.current())?`. When `schema` is `None`, buffers at most one `DEFAULT_ARROW_BATCH_ROWS` window of `RawDocumentBuf`s to call `infer_schema_specs_from_raw(&first_batch, self.projection())`, flushes those buffered raw docs into `StreamingArrowExporter`, and streams all subsequent cursor documents directly.
- `pub async fn close(&self)` — marks closed and drops the cursor so the driver issues `killCursors`.

## Edge Cases & Error Semantics

- Reads after `close()` raise `Interface("MongoDB cursor is closed")`.
- An exhausted cursor returns `None` or an empty `Vec` on later reads until `close()` is called.
- `close()` is idempotent.
- `max_docs == Some(0)` raises `ImproperConfiguration`.
- Every `std::sync::Mutex` lock (if used alongside `tokio::sync::Mutex` for non-async state) MUST recover via `.unwrap_or_else(std::sync::PoisonError::into_inner)` or `vertebra_db::py_cursor::lock_state` per PA-22; never call `.lock().unwrap()` or `.lock().expect(...)` [^cleanup-spec].

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `cursor.rs`:

1. `test_new_closed_handle_reports_closed` — `new_closed(None).is_closed()` is `true`.
2. `test_closed_handle_reads_return_interface_error` — `next_doc`, `next_raw_doc`, `next_batch`, `drain_all_raw` raise `Interface`; `close()` twice succeeds.
3. `test_zero_max_docs_rejected` — `next_batch(Some(0))` raises `ImproperConfiguration` before the closed check.
4. `test_projection_kept_on_handle` — `new_closed(Some(doc! {"a": 1}))` returns the projection.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib cursor:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] Raw reads use `advance()` plus `current()` without decoding, and `to_shm_arrow` streams directly into `StreamingArrowExporter` (`ShmArrowStreamWriter`) without `drain_all_docs()`.
- [ ] `new_closed` exists as `pub(crate)` for later tests.
- [ ] Closed reads raise `Interface`; `close()` is idempotent; any `std::sync::Mutex` lock recovers via `PoisonError::into_inner` or `vertebra_db::py_cursor::lock_state`.
- [ ] `cursor::` tests and `cargo clippy` pass.

## Notes & Discoveries

Live cursor iteration is covered by `t34`.

[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Shared Tokio runtime exports.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — PA-22 mutex poison recovery policy.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
[^crate-bson]: https://crates.io/crates/bson/3.1.0
