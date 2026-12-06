---
type: Task
id: "ch01-databricks:t21"
chapter_id: ch01-databricks
title: "Implement AsyncDatabricksClient and type stub"
description: "Add the frozen immutable_type AsyncDatabricksClient, finish module exports, and write the fail-loud _databricks.pyi stub that passes stubtest."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch01-databricks:t20"
read_set:
  - "src/rs/vertebra-databricks/src/sync_client.rs:1-120"
  - "src/rs/vertebra-databricks/src/async_cursor.rs:1-60"
  - "src/py/vertebra/_bigquery.pyi:72-120"
  - "src/py/vertebra/_bigquery.pyi:200-250"
files:
  - src/rs/vertebra-databricks/src/async_client.rs
  - src/rs/vertebra-databricks/src/lib.rs
  - src/py/vertebra/_databricks.pyi
tests: []
estimated_loc: 300
plan_revision: 4
plan_commit: a75234db
last_reviewed_commit: null
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: bigquery-pyi
    resource: src/py/vertebra/_bigquery.pyi
    title: "Reference fail-loud PEP 561 stub"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "ShmCapsule ArrowCursor handoff and extension rules"
  - id: cleanup-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "PA-22 mutex poison recovery and R5/R8 lint compliance"
tags:
  - databricks
  - pyo3
  - stubs
  - rust
  - python
---

# Implement AsyncDatabricksClient and type stub

## Objective & Scope Boundary

Add `src/async_client.rs` with `AsyncDatabricksClient` (`#[pyclass(name = "AsyncDatabricksClient", frozen, immutable_type, module = "vertebra._databricks")]`, no `Py` struct prefix), finish the module surface, and write `src/py/vertebra/_databricks.pyi` (`REQ-02`, `REQ-05`, `REQ-14`) [^bigquery-pyi] [^adr-004].

Add `pub mod async_client;` to `src/lib.rs`. Adapter files are out of scope.

## Bounded Read Manifest

- `src/rs/vertebra-databricks/src/sync_client.rs:1-120` — `build_client`, `ClientArgs`, method set.
- `src/rs/vertebra-databricks/src/async_cursor.rs:1-60` — `AsyncDatabricksCursor` and `register`.
- `src/py/vertebra/_bigquery.pyi:72-120` — Stub exports and `@final` constructor [^bigquery-pyi].
- `src/py/vertebra/_bigquery.pyi:200-250` — `cursor()` factory and cursor stub conventions.

## Symbol & Signature Contracts

- `#[pyclass(name = "AsyncDatabricksClient", frozen, immutable_type, module = "vertebra._databricks")] pub struct AsyncDatabricksClient` takes the `t20` constructor (reusing `build_client` and `vertebra_db::py_bytes` helpers) and properties. `query`, `query_arrow` (wrapping via `construct_py_arrow_cursor` [^adr-004]), `fetch_rows`, `fetch_dicts`, `fetch_value`, `execute_dml`, `cancel`, and `close` return `TaskAwaitable` from `spawn_rust_db_task_with_attr_and_cancel` with `DATABRICKS_COMPLETION_DRAINER_ATTR`. `attach_lease` (delegating to `vertebra_db::LeaseSlot`) and `cursor` stay synchronous; `cursor` returns `AsyncDatabricksCursor`.
- Module `vertebra._databricks` exposes `__version__`, `FREE_THREADED`, `GIL_USED = False`, `SyncDatabricksClient`, `AsyncDatabricksClient`, `SyncDatabricksCursor`, `AsyncDatabricksCursor`.
- `_databricks.pyi`:
  - `__all__ = ["__version__", "FREE_THREADED", "GIL_USED", "AsyncDatabricksClient", "AsyncDatabricksCursor", "SyncDatabricksClient", "SyncDatabricksCursor"]` (sorted per `RUF022` [^cleanup-spec]).
  - `@type_check_only` `TypedDict`s `DatabricksColumnSchema`, `DatabricksQueryMetadata`, `DatabricksQueryResult`.
  - `@final` classes with exact defaults, positional and keyword-only markers, and Google-style docstrings, so stubtest needs no allowlist.

## Edge Cases & Error Semantics

- The async client applies the `t20` token rule.
- Python task cancellation during `query` calls `cancel_active(None)`.
- Any `std::sync::Mutex` lock recovers poison via `.unwrap_or_else(PoisonError::into_inner)` / `vertebra_db::py_cursor::lock_state`, and no `MutexGuard` lives across an await [^cleanup-spec].

## Public-Seam Test Blueprint

- `mypy.stubtest vertebra._databricks` reports zero errors after `make dev-ext EXT=databricks` (or the `maturin develop` line below) builds the extension.
- Runtime and loopback coverage lands in `t22`.

## Verification

```bash
uv run --no-sync maturin develop --uv -m src/rs/vertebra-databricks/Cargo.toml
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-databricks --lib async_client:: --quiet
PYTHONPATH="src/py:." uv run --no-sync python -m mypy.stubtest vertebra._databricks
```

## Acceptance Criteria

- `AsyncDatabricksClient` drops the `Py` struct prefix and declares `#[pyclass(name = "AsyncDatabricksClient", frozen, immutable_type, module = "vertebra._databricks")]`.
- `vertebra._databricks` builds with `gil_used = false` and exports the seven names.
- `mypy.stubtest vertebra._databricks` passes with no allowlist.

## Notes & Discoveries

None yet.

[^bigquery-pyi]: `src/py/vertebra/_bigquery.pyi` — Reference PEP 561 stub.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Cross-extension `ShmCapsule` rules.
[^cleanup-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — PA-22 mutex poison recovery and R5/R8 lint compliance.
