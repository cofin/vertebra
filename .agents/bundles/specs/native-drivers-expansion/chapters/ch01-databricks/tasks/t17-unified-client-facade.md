---
type: Task
id: "ch01-databricks:t17"
chapter_id: ch01-databricks
title: "Implement unified DatabricksClient facade and hoist LeaseSlot"
description: "Hoist LeaseSlot into vertebra-db and add DatabricksClient routing warehouse paths to REST and cluster paths to Thrift, exposing the single statement runner, streaming Arrow SHM output, cancel, and close."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t16"
read_set:
  - "src/rs/vertebra-db/src/lease_guard.rs:1-48"
  - "src/rs/vertebra-db/src/lib.rs:49-105"
  - "src/rs/vertebra-databricks/src/rest_results.rs:1-60"
  - "src/rs/vertebra-databricks/src/thrift_fetch.rs:1-60"
  - "src/rs/vertebra-databricks/src/arrow_rows.rs:1-40"
files:
  - src/rs/vertebra-db/src/lease_guard.rs
  - src/rs/vertebra-db/src/lib.rs
  - src/rs/vertebra-databricks/src/client.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-db/src/lease_guard.rs
  - src/rs/vertebra-databricks/src/client.rs
  - src/rs/vertebra-databricks/tests/databricks_client_tests.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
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
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "R3 cross-crate deduplication and PA-22 mutex poison recovery policy"
tags:
  - databricks
  - client
  - rust
---

# Implement unified DatabricksClient facade and hoist LeaseSlot

## Objective & Scope Boundary

Hoist `LeaseSlot` into `src/rs/vertebra-db/src/lease_guard.rs` (re-exported as `vertebra_db::LeaseSlot` under `#[cfg(feature = "pyo3")]`) so `ch01`, `ch03`, and `ch04` share one thread-safe lease slot [^db-lease-guard] [^cleanup-spec]. Add `src/client.rs` with `DatabricksClient`, the single statement runner for both transports (`REQ-06`, `REQ-10`, `REQ-12`, `REQ-14`) [^adr-006].

Add `pub mod client;` to `src/rs/vertebra-databricks/src/lib.rs`. No PyO3 classes in `vertebra-databricks` yet.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/lease_guard.rs:1-48` — `LeaseGuard::new`, `release`, `is_held` [^db-lease-guard].
- `src/rs/vertebra-db/src/lib.rs:49-105` — `install_rustls_provider` and `#[cfg(feature = "pyo3")] pub use lease_guard::LeaseGuard;`.
- `src/rs/vertebra-databricks/src/rest_results.rs:1-60` — `RestExecutionOutcome`, `RestArrowShmOutcome`, `execute_raw`, `execute_arrow_shm_raw`.
- `src/rs/vertebra-databricks/src/thrift_fetch.rs:1-60` — `ThriftExecutionOutcome`, `ThriftArrowShmOutcome`, `execute_raw`, `execute_arrow_shm_raw`.
- `src/rs/vertebra-databricks/src/arrow_rows.rs:1-40` — `write_inline_result_to_shm`, `arrow_streams_to_rows`.

## Symbol & Signature Contracts

- In `src/rs/vertebra-db/src/lease_guard.rs` (re-exported in `src/rs/vertebra-db/src/lib.rs` alongside `LeaseGuard` under `#[cfg(feature = "pyo3")]`, with zero Arrow imports):
  - `#[derive(Debug, Default)] pub struct LeaseSlot { inner: Mutex<Option<LeaseGuard>> }`:
    - `pub const fn new() -> Self`
    - `pub fn attach(&self, py: Python<'_>, guard: LeaseGuard)` takes any prior guard under `self.inner.lock().unwrap_or_else(PoisonError::into_inner)`, releases it outside the lock via `prior.release(py)`, and stores the new guard.
    - `pub fn release(&self, py: Python<'_>)` takes any held guard under `self.inner.lock().unwrap_or_else(PoisonError::into_inner)` and calls `guard.release(py)` outside the lock.
    - `pub fn is_held(&self) -> bool`.
    - Dropping `LeaseSlot` drops any held `LeaseGuard`, releasing the broker lease automatically.
- In `src/rs/vertebra-databricks/src/client.rs`:
  - `pub struct DatabricksClientConfig { host: String, http_path: String, warehouse_id: Option<String>, catalog, schema, protocol: ProtocolMode, wait_timeout_secs: u64 /* 30 */, query_timeout_ms: Option<u64>, disposition: ResultDisposition, ca_pem: Option<Vec<u8>>, user_agent: String }`.
  - `pub struct ArrowShmOutcome { shm_name: String, byte_len: usize, row_count: usize, region: Arc<ShmRegion>, statement_id: Option<String> }`.
  - `pub struct DatabricksClient`:
    - `pub fn new(config, token_source) -> Result<Self, DatabricksError>` calls `vertebra_db::install_rustls_provider()`, normalizes the base URL, and calls `parse_http_path`. `Warehouse` uses `Transport::Rest` unless `protocol` is `Thrift`; `Cluster`, `CustomThrift`, and explicit `Thrift` use `Transport::Thrift`.
    - `protocol_name() -> &'static str` (`"rest"` or `"thrift"`), `host()`, `http_path()`, `warehouse_id()`, `ensure_open()`, `is_closed()`.
    - Stores `lease: vertebra_db::LeaseSlot`; `attach_lease(&self, py, guard: LeaseGuard)` and `release_lease(&self, py)` delegate directly to `self.lease`.
    - `pub async fn execute_statement(&self, sql, opts) -> Result<DatabricksQueryResult, DatabricksError>` — the single runner. Arrow streams decode with `arrow_streams_to_rows`; `num_dml_affected_rows` comes from `extract_dml_rowcount` [^adr-006].
    - `pub async fn execute_arrow_shm(&self, sql, opts) -> Result<ArrowShmOutcome, DatabricksError>` calls `RestStatementClient::execute_arrow_shm_raw` or `ThriftHttpClient::execute_arrow_shm_raw` so external links stream directly into `ShmArrowStreamWriter`, and writes inline or columnar rows with `write_inline_result_to_shm`, with no Python row objects.
    - `pub async fn cancel_active(&self, statement_id: Option<&str>) -> Result<(), DatabricksError>` cancels the given REST id, or the active REST statement or Thrift operation; no-op when idle.
    - `pub async fn close_async(&self) -> Result<(), DatabricksError>` marks closed and closes the Thrift session; idempotent.

## Edge Cases & Error Semantics

- Execution after `close_async()` returns `Closed`.
- A second `close_async()` returns `Ok(())` and sends no second `CloseSession`.
- Every `std::sync::Mutex::lock()` (`LeaseSlot`, `active_rest_id`, `active_thrift_op`) recovers poison via `.unwrap_or_else(PoisonError::into_inner)` and never holds a lock across `.await` or Python callbacks [^cleanup-spec].
- Parameters on `Transport::Thrift` pass through to `ThriftHttpClient::execute_raw`, which sends them as `TSparkParameter` field `1288`. On `Transport::Rest`, positional parameters are rewritten to `:vtb_p<n>`.
- Hosts starting with `http://` are allowed for loopback tests; bare hostnames get `https://`. Blank hosts and other schemes return `InvalidArgument`.

## Public-Seam Test Blueprint

Unit tests in `src/rs/vertebra-db/src/lease_guard.rs` and `src/rs/vertebra-databricks/src/client.rs`:

- `LeaseSlot`: replacement releases the previous guard once, `release` releases at most once, and dropping `LeaseSlot` releases a held guard.
- `/sql/1.0/endpoints/abc` is `"rest"` under `Auto` and `"thrift"` under `Thrift`.
- `/sql/protocolv1/o/10/c-1` is `"thrift"` under `Auto` and `InvalidArgument` under `Rest`.
- `close_async()` is idempotent and `ensure_open()` then returns `Closed`.
- `attach_lease` delegates to `LeaseSlot` and releases on replacement, `release_lease`, and drop.
- Blank host and `ftp://example.com` return `InvalidArgument`.

Loopback tests in `tests/databricks_client_tests.rs`:

- A Thrift-transport `execute_statement` with one positional parameter sends field `1288` with `ordinal = 1`, and returns the rows.
- A REST-transport `execute_statement` with one positional parameter sends `:vtb_p0` in the statement.
- `execute_arrow_shm` over REST returns an SHM region streamed directly into `ShmArrowStreamWriter` with the expected row count.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-db --features pyo3 --lib lease_guard:: --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib client:: --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --test databricks_client_tests --quiet
! cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-databricks -e normal -i ring 2>/dev/null | grep -q '^ring v'
```

## Acceptance Criteria

- `vertebra_db::LeaseSlot` is exported under `#[cfg(feature = "pyo3")]` without pulling Arrow into `vertebra-redis`/`vertebra-valkey`.
- One `DatabricksClient` serves REST warehouse paths and Thrift cluster paths, forwards parameters on both, and streams Arrow SHM results directly.
- Every `std::sync::Mutex` lock recovers poison via `.unwrap_or_else(PoisonError::into_inner)`.
- The `ring` audit prints no `ring v` line.

## Notes & Discoveries

None yet.

[^db-lease-guard]: `src/rs/vertebra-db/src/lease_guard.rs` — RAII broker lease guard.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Single runner and checkout lease rules.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — R3 cross-crate deduplication and PA-22 mutex poison recovery policy.
