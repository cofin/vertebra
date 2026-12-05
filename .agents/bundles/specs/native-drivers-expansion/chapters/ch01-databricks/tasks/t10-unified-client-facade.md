---
type: Task
id: "ch01-databricks:t10"
chapter_id: ch01-databricks
title: "Implement unified DatabricksClient facade and statement runner"
description: "Add DatabricksClient routing warehouse paths to REST and cluster paths to Thrift, exposing one shared statement runner, cancel, and LeaseGuard."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t09"
read_set:
  - "src/rs/vertebra-db/src/lease_guard.rs:1-48"
  - "src/rs/vertebra-db/src/lib.rs:49-54"
  - "src/rs/vertebra-databricks/src/rest_client.rs:1-70"
  - "src/rs/vertebra-databricks/src/thrift_client.rs:1-70"
files:
  - src/rs/vertebra-databricks/src/client.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/client.rs
estimated_loc: 185
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: db-lease-guard
    resource: src/rs/vertebra-db/src/lease_guard.rs
    title: "RAII broker LeaseGuard"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Single statement runner and connection-scoped broker leases"
tags:
  - databricks
  - client
  - rust
---

# Implement unified DatabricksClient facade and statement runner

## Objective & Scope Boundary

Create `src/rs/vertebra-databricks/src/client.rs` providing one `DatabricksClient` facade and one shared statement runner dispatching warehouse paths to `RestStatementClient` and cluster paths to `ThriftHttpClient`, installing `aws-lc-rs`, tracking active statements for cancellation, and owning `LeaseGuard` (`REQ-06`, `REQ-10`, `REQ-12`, `REQ-14`).

Add `pub mod client;` to `src/rs/vertebra-databricks/src/lib.rs`. Do not add cursor or `#[pymodule]` exports here.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/lease_guard.rs:1-48` — `LeaseGuard::new` and `release`.
- `src/rs/vertebra-db/src/lib.rs:49-54` — `install_rustls_provider`.
- `src/rs/vertebra-databricks/src/rest_client.rs:1-70` — `RestStatementClient` API.
- `src/rs/vertebra-databricks/src/thrift_client.rs:1-70` — `ThriftHttpClient` API.

## Symbol & Signature Contracts

- `pub struct DatabricksClientConfig`:
  - `pub host: String` (hostname or full `http(s)://host[:port]` base URL for loopback testing; default scheme `https`).
  - `pub http_path: String`
  - `pub warehouse_id: Option<String>`
  - `pub catalog: Option<String>`
  - `pub schema: Option<String>`
  - `pub protocol: ProtocolMode`
  - `pub wait_timeout_secs: u64` (default `30`)
  - `pub query_timeout_ms: Option<u64>`
  - `pub disposition: ResultDisposition` (default `ExternalLinks`)
  - `pub ca_pem: Option<Vec<u8>>`
  - `pub user_agent: String`
- `pub struct ArrowShmOutcome`:
  - `pub shm_name: String`, `pub byte_len: usize`, `pub row_count: usize`, `pub region: Arc<ShmRegion>`, `pub statement_id: Option<String>`.
- `pub struct DatabricksClient`:
  - `pub fn new(config: DatabricksClientConfig, token_source: TokenSource) -> Result<Self, DatabricksError>`:
    - Calls `vertebra_db::install_rustls_provider()`.
    - Normalizes `base_url` (rejects empty host or unsupported scheme outside `http`/`https`).
    - Calls `parse_http_path(&config.http_path, config.warehouse_id.as_deref(), config.protocol)`.
    - Instantiates `Transport::Rest` for `Warehouse` unless `protocol` equals `ProtocolMode::Thrift`. Instantiates `Transport::Thrift` for `Cluster`, `CustomThrift`, or explicit `ProtocolMode::Thrift`.
  - `pub fn protocol_name(&self) -> &'static str` (`"rest"` or `"thrift"`).
  - `pub fn host(&self) -> &str`, `pub fn http_path(&self) -> &str`, `pub fn warehouse_id(&self) -> Option<&str>`.
  - `pub fn ensure_open(&self) -> Result<(), DatabricksError>` (returns `DatabricksError::Closed` after `close()`).
  - `pub fn is_closed(&self) -> bool`.
  - `pub fn attach_lease(&self, py: Python<'_>, guard: LeaseGuard)` (releases any previously held guard before storing the new one).
  - `pub fn release_lease(&self, py: Python<'_>)`.
  - `pub async fn execute_statement(&self, sql: &str, opts: &DatabricksQueryOptions) -> Result<DatabricksQueryResult, DatabricksError>` — THE single statement runner producing decoded `DatabricksQueryResult` (using `arrow_streams_to_rows` when REST/Thrift return Arrow IPC streams, populating `columns`, `schema`, `rows`, `total_rows`, `num_dml_affected_rows`, `statement_id`).
  - `pub async fn execute_arrow_shm(&self, sql: &str, opts: &DatabricksQueryOptions) -> Result<ArrowShmOutcome, DatabricksError>` — writes REST/Thrift Arrow IPC streams (or inline/columnar fallback rows) directly into an unregistered `/vtb-dbx-*` `ShmRegion` without intermediate Python row construction.
  - `pub async fn cancel_active(&self, statement_id: Option<&str>) -> Result<(), DatabricksError>` — cancels explicit `statement_id` (REST) or currently active REST statement / Thrift operation handle; idempotent no-op when nothing is active.
  - `pub async fn close_async(&self) -> Result<(), DatabricksError>` — marks closed atomically, calls `ThriftHttpClient::close_session` when on Thrift; idempotent.

## Edge Cases & Error Semantics

- Calling `execute_statement` or `execute_arrow_shm` after `close_async()` returns `DatabricksError::Closed` immediately.
- Calling `close_async()` twice returns `Ok(())` without double-closing Thrift sessions.
- Parameterized queries on Thrift mode: when `opts.parameters` is non-empty on `Transport::Thrift`, return `DatabricksError::InvalidArgument` with a clear message instructing callers to substitute literals or use REST v2.0 for structured parameters.
- Explicit `host` starting with `http://` is permitted so loopback harnesses work without TLS; bare hostnames always prefix `https://`.
- `LeaseGuard` is wrapped in `std::sync::Mutex<Option<LeaseGuard>>` so `Drop` on `DatabricksClient` guarantees lease release even if `close()` is skipped.

## Public-Seam Test Blueprint

- Unit tests in `src/client.rs`:
  - Warehouse path `/sql/1.0/endpoints/abc` selects `protocol_name() == "rest"` under `Auto` and `"thrift"` under `Thrift`.
  - Cluster path `/sql/protocolv1/o/10/c-1` selects `protocol_name() == "thrift"` under `Auto` and fails with `InvalidArgument` under `Rest`.
  - `close_async()` is idempotent and makes subsequent `ensure_open()` return `Closed`.
  - `attach_lease` invokes the previous release callable on replacement and invokes the active release callable on `release_lease` and on client `Drop`.
  - Rejects blank host or `ftp://example.com` scheme with `InvalidArgument`.

## Verification

Run `client` library unit tests and confirm zero `ring` edges.

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib client --quiet
```

## Acceptance Criteria

- One `DatabricksClient` type dispatches both REST warehouse paths and Thrift cluster paths.
- `execute_statement` and `execute_arrow_shm` share the single transport execution path.
- `LeaseGuard` releases reliably on `close`, replacement, and `Drop`.

## Notes & Discoveries

- Keeping `execute_arrow_shm` directly over `RestExecutionOutcome::ArrowStreams` avoids decoding Arrow batches into `DatabricksCellValue` during zero-copy `select_to_arrow` calls.

[^db-lease-guard]: `src/rs/vertebra-db/src/lease_guard.rs` — RAII broker lease guard.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Single runner and checkout lease rules.
