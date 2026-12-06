---
type: Task
id: "ch02-mongodb:t13"
chapter_id: ch02-mongodb
title: "Implement async MongoEngine over mongodb 3.10.2"
description: "Create src/rs/vertebra-mongodb/src/engine.rs wrapping mongodb::Client with lazy initialization, command, aggregate, find, and list APIs, and bounded immediate shutdown."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t12"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
  - "src/rs/vertebra-redis/src/py_client.rs:23-35"
files:
  - src/rs/vertebra-mongodb/src/engine.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/engine.rs
estimated_loc: 300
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
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-21 command, aggregate, find, and list surface"
  - id: crate-mongodb
    resource: https://crates.io/crates/mongodb/3.10.2
    title: "mongodb::Client, Database, Collection, and Client::shutdown().immediate"
tags:
  - rust
  - mongodb
  - async
  - tokio
---

# t13 — Implement async `MongoEngine` over `mongodb` 3.10.2

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/engine.rs` and add `pub mod engine;` to `lib.rs`. `MongoEngine` wraps `mongodb::Client` with lazy initialization through `tokio::sync::OnceCell`, owns the `TempCaFile`, and closes idempotently [^root-spec]. PyO3 bindings live in `t14`–`t18`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:15-24` — Shared Tokio runtime exports.
- `src/rs/vertebra-redis/src/py_client.rs:23-35` — Option validation before dispatching async work.

## Symbol & Signature Contracts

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

pub struct MongoEngine { /* Arc<MongoClientConfig>, OnceCell<InitializedClient { client, ca_file: Option<Arc<TempCaFile>> }>, closed: AtomicBool */ }
```

`MongoEngine` methods:

- `pub fn new(config: MongoClientConfig) -> Result<Self, MongoError>` (validates without network).
- `pub fn is_closed(&self) -> bool`, `pub fn decode_options(&self) -> DecodeOptions`, `pub fn redacted_uri(&self) -> String`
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
- `pub(crate) async fn ensure_client(&self) -> Result<&mongodb::Client, MongoError>`
- `pub async fn close(&self)`

## Edge Cases & Error Semantics

- Methods after `close()` raise `Interface("MongoDB client is closed")`.
- `close()` is idempotent. On an initialized client it calls `client.clone().shutdown().immediate(true).await`. `mongodb` `3.10.2` `shutdown()` without `immediate` waits for every live cursor and session handle, so it could hang while a `MongoCursorHandle` lives [^crate-mongodb].
- `resolve_database_name` order: `override_db`, `config.default_database`, `ClientOptions::default_database`, else `ImproperConfiguration` (`ping` defaults to `"admin"`).
- An empty `collection` on `find` raises `ImproperConfiguration`. `batch_size: Some(n)` passes through unchanged, including `0`.
- `run_cursor_command` and database `aggregate` results convert with `.with_type::<RawDocumentBuf>()`.
- `run_raw_command` bytes that fail `RawDocumentBuf::from_bytes` raise `Data` before any network call.
- `params.collection == None` runs database-level `db.aggregate(...)`; otherwise `db.collection::<RawDocumentBuf>(name).aggregate(...)`.
- `InitializedClient` holds `Arc<TempCaFile>` so the CA file lives as long as the client.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `engine.rs`:

1. `test_new_validates_without_network` — `mongodb://127.0.0.1:1` builds instantly with `is_closed() == false`.
2. `test_closed_engine_returns_interface_error` — `close()` twice, then `ping`, `run_command`, `find`, `aggregate`, `list_collection_names` raise `Interface`.
3. `test_resolve_database_name_precedence` — override, config, URI path, then missing error.
4. `test_run_raw_command_rejects_malformed_bson_offline` — `vec![1, 2]` raises `Data`.
5. `test_empty_collection_rejected_on_find` — empty name raises `ImproperConfiguration`.
6. `test_close_returns_while_cursor_handle_alive` — initialize the client via `ensure_client()` against `mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200`, keep a `MongoCursorHandle::new_closed(None)` alive, and assert `tokio::time::timeout(Duration::from_secs(5), engine.close())` returns `Ok`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib engine:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] `MongoEngine` covers every REQ-21 command, cursor, and list method.
- [ ] `close()` uses `shutdown().immediate(true)` and returns within the test bound while a cursor handle lives.
- [ ] Closed engines raise `Interface`; `close()` is idempotent.
- [ ] `engine::` tests and `cargo clippy` pass.

## Notes & Discoveries

Use `compat-3-3-0` fluent actions (`.max_time(...)`, `.allow_disk_use(...)`, `.batch_size(...)`, `.projection(...)`, `.sort(...)`, `.limit(...)`, `.skip(...)`). `t34` closes a live client with an open server cursor.

[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-21 command and cursor requirements.
[^crate-mongodb]: https://crates.io/crates/mongodb/3.10.2
