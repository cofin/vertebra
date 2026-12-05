---
type: Task
id: "ch02-mongodb:t08"
chapter_id: ch02-mongodb
title: "Implement async MongoEngine and typed or raw cursor state on mongodb 3.10.2"
description: "Create src/rs/vertebra-mongodb/src/engine.rs wrapping mongodb::Client with lazy initialization, command/aggregate/find/list APIs, and batch cursors."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t07"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
  - "src/rs/vertebra-redis/src/py_client.rs:23-35"
files:
  - src/rs/vertebra-mongodb/src/engine.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/engine.rs
estimated_loc: 245
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-21 command, aggregate, find, list, and raw cursor surface"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "mongodb::Client, Database, Collection, and Cursor APIs"
  - id: crate-bson
    resource: https://crates.io/crates/bson/3.1.0
    title: "bson::Document and RawDocumentBuf"
tags:
  - rust
  - mongodb
  - async
  - tokio
---

# t08 — Implement async `MongoEngine` and typed or raw cursor state on `mongodb` 3.10.2

## Objective & Scope Boundary

Implement `MongoEngine` and `MongoCursorHandle` in `src/rs/vertebra-mongodb/src/engine.rs` and declare `pub mod engine;` in `lib.rs` [^root-spec]. Wrap `mongodb::Client` with lazy thread-safe initialization via `tokio::sync::OnceCell`, `TempCaFile` lifetime ownership, and idempotent close semantics. PyO3 class bindings live in `t09` and `t10`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:15-24` — Shared Tokio runtime handle exports.
- `src/rs/vertebra-redis/src/py_client.rs:23-35` — Option validation pattern prior to dispatching async work.

## Symbol & Signature Contracts

Define in `src/rs/vertebra-mongodb/src/engine.rs`:

```rust
pub struct FindParams {
    pub database: Option<String>,
    pub collection: String,
    pub filter: bson::Document,
    pub projection: Option<bson::Document>,
    pub sort: Option<bson::Document>,
    pub limit: Option<i64>,
    pub skip: Option<u64>,
    pub max_time_ms: Option<u64>,
    pub batch_size: Option<u32>,
}

pub struct AggregateParams {
    pub database: Option<String>,
    pub collection: Option<String>,
    pub pipeline: Vec<bson::Document>,
    pub max_time_ms: Option<u64>,
    pub allow_disk_use: Option<bool>,
    pub batch_size: Option<u32>,
}

pub struct MongoCursorHandle { /* tokio::sync::Mutex<Option<mongodb::Cursor<bson::RawDocumentBuf>>> + closed AtomicBool + projection Option<bson::Document> */ }

pub struct MongoEngine { /* config Arc<MongoClientConfig>, state tokio::sync::OnceCell<InitializedClient>, closed AtomicBool */ }
```

Required `MongoEngine` methods:

- `pub fn new(config: MongoClientConfig) -> Result<Self, MongoError>` (validates config synchronously without touching the network).
- `pub fn is_closed(&self) -> bool`
- `pub fn decode_options(&self) -> DecodeOptions`
- `pub fn redacted_uri(&self) -> String`
- `pub fn resolve_database_name(&self, override_db: Option<&str>) -> Result<String, MongoError>`
- `pub async fn ping(&self, database: Option<&str>) -> Result<bool, MongoError>`
- `pub async fn run_command(&self, database: Option<&str>, command: bson::Document) -> Result<bson::Document, MongoError>`
- `pub async fn run_raw_command(&self, database: Option<&str>, command_bytes: Vec<u8>) -> Result<Vec<u8>, MongoError>`
- `pub async fn run_cursor_command(&self, database: Option<&str>, command: bson::Document, batch_size: Option<u32>) -> Result<MongoCursorHandle, MongoError>`
- `pub async fn aggregate(&self, params: AggregateParams) -> Result<MongoCursorHandle, MongoError>`
- `pub async fn find(&self, params: FindParams) -> Result<MongoCursorHandle, MongoError>`
- `pub async fn list_databases(&self, filter: Option<bson::Document>, name_only: Option<bool>) -> Result<Vec<bson::Document>, MongoError>`
- `pub async fn list_collections(&self, database: Option<&str>, filter: Option<bson::Document>, name_only: Option<bool>, batch_size: Option<u32>) -> Result<Vec<bson::Document>, MongoError>`
- `pub async fn list_collection_names(&self, database: Option<&str>, filter: Option<bson::Document>) -> Result<Vec<String>, MongoError>`
- `pub async fn close(&self)`

Required `MongoCursorHandle` methods:

- `pub fn is_closed(&self) -> bool`
- `pub fn projection(&self) -> Option<&bson::Document>`
- `pub async fn next_raw_doc(&self) -> Result<Option<Vec<u8>>, MongoError>` (uses `cursor.advance().await` + `cursor.current().as_bytes().to_vec()`, zero intermediate `Document` decoding) [^crate-mongodb] [^crate-bson].
- `pub async fn next_raw_batch(&self, max_docs: Option<usize>) -> Result<Vec<Vec<u8>>, MongoError>`
- `pub async fn next_doc(&self) -> Result<Option<bson::Document>, MongoError>`
- `pub async fn next_batch(&self, max_docs: Option<usize>) -> Result<Vec<bson::Document>, MongoError>`
- `pub async fn drain_all_raw(&self) -> Result<Vec<Vec<u8>>, MongoError>`
- `pub async fn drain_all_docs(&self) -> Result<Vec<bson::Document>, MongoError>`
- `pub async fn to_shm_arrow(&self, schema: Option<&[(String, String)]>) -> Result<ShmArrowBatchPart, MongoError>`
- `pub async fn close(&self)` (marks closed and drops underlying cursor inside mutex so MongoDB issues `killCursors` asynchronously).

## Edge Cases & Error Semantics

- Any engine method called after `close()` returns `MongoError::Interface("MongoDB client is closed")`.
- Any cursor read called after `close()` returns `MongoError::Interface("MongoDB cursor is closed")`.
- Exhausting a cursor marks it closed cleanly on subsequent `None` / empty `Vec` reads rather than raising `InterfaceError` until `close()` is called explicitly.
- `close()` is idempotent on both `MongoEngine` and `MongoCursorHandle`; closing a second time returns immediately.
- `resolve_database_name` checks `override_db`, then `config.default_database`, then `ClientOptions::default_database`, falling back to `MongoError::ImproperConfiguration` when none is supplied (`ping` defaults to `"admin"`).
- Reject empty `collection` string on `find` with `ImproperConfiguration`. Forward `batch_size: Some(n)` verbatim because MongoDB treats `Some(0)` as requesting an empty initial batch prior to `getMore`.
- Convert `Cursor<Document>` returned by `db.run_cursor_command(...)` and `db.aggregate(...)` via `.with_type::<bson::RawDocumentBuf>()` so every cursor shares `MongoCursorHandle`'s `Cursor<RawDocumentBuf>` representation.
- Reject `run_raw_command` bytes that fail `RawDocumentBuf::from_bytes` validation with `MongoError::Data` before hitting the wire.
- Database-level `aggregate` (`params.collection.is_none()`) executes `db.aggregate(params.pipeline)` (for `$currentOp`, `$listLocalSessions`, etc.); collection-level executes `db.collection::<RawDocumentBuf>(name).aggregate(params.pipeline)`.
- Hold `Arc<TempCaFile>` inside `InitializedClient` so the TLS CA file remains on disk across reconnects until `MongoEngine` drops.
- When closing an already-initialized `MongoEngine`, call `client.clone().shutdown().await` on explicit `close()` so background server monitoring tasks stop promptly.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `src/rs/vertebra-mongodb/src/engine.rs`:

1. `test_new_validates_without_network` — construct `MongoEngine` for an unroutable port with `5000` ms timeout; assert `new()` succeeds immediately with `is_closed() == false`.
2. `test_closed_engine_returns_interface_error` — call `close().await` twice (idempotent), then assert `ping`, `run_command`, `find`, `aggregate`, and `list_collection_names` all return `MongoError::Interface`.
3. `test_resolve_database_name_precedence` — test explicit override > config `default_database` > URI path > missing error.
4. `test_run_raw_command_rejects_malformed_bson_offline` — pass truncated bytes `[1, 2].to_vec()` and assert `MongoError::Data`.
5. `test_empty_collection_rejected_on_find` — pass empty string collection name and assert `MongoError::ImproperConfiguration`.
6. `test_closed_cursor_handle_returns_interface_error` — construct empty/closed `MongoCursorHandle`, call `close().await` twice, assert `next_doc().await` returns `MongoError::Interface`.

## Verification

```bash
# Run engine and cursor state unit tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb engine::tests --quiet

# Check clippy with warnings denied
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] `MongoEngine` supports every command, cursor command, aggregate, find, and list method required by REQ-21.
- [ ] `MongoCursorHandle` streams raw BSON bytes via `advance()` + `current()` without double-decoding.
- [ ] `TempCaFile` stays alive for the lifetime of the initialized `mongodb::Client`.
- [ ] Closed engine and closed cursor methods return `MongoError::Interface`, and `close()` is idempotent.
- [ ] All `engine::tests` and `cargo clippy` checks pass.

## Notes & Discoveries

Verify `mongodb` `3.10.2` builder chains (`.max_time(...)`, `.allow_disk_use(...)`, `.batch_size(...)`, `.projection(...)`, `.sort(...)`, `.limit(...)`, `.skip(...)`) using `compat-3-3-0` fluent action futures.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-21 command and cursor requirements.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
[^crate-bson]: https://crates.io/crates/bson/3.1.0
