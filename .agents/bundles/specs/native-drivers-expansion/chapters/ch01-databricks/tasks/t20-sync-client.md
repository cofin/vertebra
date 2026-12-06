---
type: Task
id: "ch01-databricks:t20"
chapter_id: ch01-databricks
title: "Implement SyncDatabricksClient"
description: "Add the frozen immutable_type SyncDatabricksClient PyO3 class using hoisted run_sync_with_completion_queue, LeaseSlot, py_bytes helpers, cursor factory, and module registration."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t19"
read_set:
  - "src/rs/vertebra-bigquery/src/lib.rs:810-874"
  - "src/rs/vertebra-db/src/py_async.rs:60-115"
  - "src/rs/vertebra-databricks/src/client.rs:1-120"
  - "src/rs/vertebra-databricks/src/cursor.rs:1-120"
files:
  - src/rs/vertebra-databricks/src/sync_client.rs
  - src/rs/vertebra-databricks/src/lib.rs
tests:
  - src/rs/vertebra-databricks/src/sync_client.rs
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-lib
    resource: src/rs/vertebra-bigquery/src/lib.rs
    title: "Reference gil_used = false module entry point"
  - id: db-py-async
    resource: src/rs/vertebra-db/src/py_async.rs
    title: "construct_py_arrow_cursor, ShmCapsule wrapping, and run_sync_with_completion_queue"
  - id: cleanup-py-bytes
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t10-db-python-bytes-helpers.md
    title: "Shared vertebra_db::py_bytes copy_bytes_like and copy_contiguous_buffer helpers"
  - id: adr-006
    resource: .agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md
    title: "Single statement runner and leases"
tags:
  - databricks
  - pyo3
  - rust
---

# Implement SyncDatabricksClient

## Objective & Scope Boundary

Add `src/sync_client.rs` with `SyncDatabricksClient` (`#[pyclass(name = "SyncDatabricksClient", frozen, immutable_type, module = "vertebra._databricks")]`, no `Py` struct prefix) and the constructor parsing shared with `t21` (`REQ-02`, `REQ-03`, `REQ-14`) [^bigquery-lib] [^adr-006].

Add `pub mod sync_client;` to `src/lib.rs` and register `SyncDatabricksClient` and `SyncDatabricksCursor` in `#[pymodule(gil_used = false)] _databricks`.

## Bounded Read Manifest

- `src/rs/vertebra-bigquery/src/lib.rs:810-874` — Single-call method pattern and module entry point [^bigquery-lib].
- `src/rs/vertebra-db/src/py_async.rs:60-115` — `wrap_shm_region_capsule`, `construct_py_arrow_cursor`, and hoisted `run_sync_with_completion_queue` [^db-py-async].
- `src/rs/vertebra-databricks/src/client.rs:1-120` — `DatabricksClient` and `LeaseSlot` delegation.
- `src/rs/vertebra-databricks/src/cursor.rs:1-120` — Helpers.

## Symbol & Signature Contracts

Constructor (shared by both clients through `pub(crate) fn build_client(args: ClientArgs) -> PyResult<Arc<DatabricksClient>>`):

```python
def __new__(
    cls,
    host: str,
    http_path: str = "",
    *,
    token: str | None = None,
    token_provider: Callable[[bool], str] | None = None,
    warehouse_id: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    protocol: str = "auto",
    wait_timeout_secs: int = 30,
    query_timeout_ms: int | None = None,
    disposition: str = "external_links",
    ca_pem: bytes | None = None,
    user_agent: str | None = None,
) -> Self: ...
```

- `#[pyclass(name = "SyncDatabricksClient", frozen, immutable_type, module = "vertebra._databricks")] pub struct SyncDatabricksClient`.
- When extracting bytes-like buffers (such as `ca_pem`), reuse `vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer}` instead of re-implementing `PyByteArray`/`PyBuffer` extraction [^cleanup-py-bytes].
- Properties: `host`, `http_path`, `warehouse_id`, `protocol`, `closed`.
- Methods (GIL detached via `vertebra_db::py_async::run_sync_with_completion_queue` [^db-py-async]):
  - `query(sql, *, parameters_json=None, catalog=None, schema=None, wait_timeout_secs=None, query_timeout_ms=None, disposition=None, byte_limit=None, row_limit=None) -> dict` (`columns`, `schema`, `rows`, `metadata`).
  - `query_arrow(...same keywords...) -> ArrowCursor` via `execute_arrow_shm` and `construct_py_arrow_cursor`.
  - `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml` with `(sql, *, parameters_json=None, catalog=None, schema=None, query_timeout_ms=None)`.
  - `cancel(statement_id=None)`, `attach_lease(release)` (delegates to `DatabricksClient` / `vertebra_db::LeaseSlot`), `close()`.
  - `cursor(*, catalog=None, schema=None, wait_timeout_secs=None, query_timeout_ms=None, disposition=None, param_encoder=None, lazy_begin=False) -> SyncDatabricksCursor`.

## Edge Cases & Error Semantics

- Supply exactly one of `token` or `token_provider`. Neither or both raises `InterfaceError`.
- A non-callable `token_provider` raises `TypeError`.
- Invalid `protocol` or `disposition`, or a cluster path with `protocol="rest"`, raises `InterfaceError` through `databricks_error_to_py`.
- `fetch_value` returns `None` for zero rows or zero columns.
- `execute_dml` returns `(num_dml_affected_rows or 0, None)`.
- Every method goes through `DatabricksClient::execute_statement` or `execute_arrow_shm`; there is no second execution path [^adr-006].
- `close()` calls `close_async()` through `run_sync_with_completion_queue` and releases the `LeaseSlot`.

## Public-Seam Test Blueprint

Unit tests in `src/sync_client.rs` under `Python::attach`:

- `build_client` with neither token, both tokens, and a non-callable provider raises `InterfaceError`, `InterfaceError`, and `TypeError`.
- `build_client` with a cluster path and `protocol="rest"` raises `InterfaceError`.
- `fetch_value` and `execute_dml` result shaping over a hand-built `DatabricksQueryResult`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib sync_client:: --quiet
```

## Acceptance Criteria

- `SyncDatabricksClient` drops the `Py` struct prefix, declares `#[pyclass(name = "SyncDatabricksClient", frozen, immutable_type, module = "vertebra._databricks")]`, and uses `vertebra_db::py_async::run_sync_with_completion_queue`.
- The token rule raises exactly the errors above.
- `SyncDatabricksClient` and `SyncDatabricksCursor` are registered in `vertebra._databricks`, and `sync_client::` tests pass.

## Notes & Discoveries

None yet.

[^bigquery-lib]: `src/rs/vertebra-bigquery/src/lib.rs` — Reference PyO3 module entry point.
[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Arrow cursor construction and sync completion queue helpers.
[^cleanup-py-bytes]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch09-rust-drivers/tasks/t10-db-python-bytes-helpers.md` — Shared `vertebra_db::py_bytes` extraction helpers.
[^adr-006]: `.agents/bundles/knowledge/decisions/adr-006-native-cursor-and-connection-scoped-leases.md` — Single runner rules.
