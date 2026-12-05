---
type: Task
id: "ch02-mongodb:t09"
chapter_id: ch02-mongodb
title: "Expose sync and async typed and raw PyO3 cursor classes"
description: "Create src/rs/vertebra-mongodb/src/py_cursor.rs exposing SyncMongoDBCursor, AsyncMongoDBCursor, SyncMongoDBRawCursor, and AsyncMongoDBRawCursor with Arrow ShmCapsule handoff."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t08"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:93-110"
  - "src/rs/vertebra-redis/src/py_client.rs:121-140"
  - "src/rs/vertebra-mssql/src/lib.rs:635-650"
files:
  - src/rs/vertebra-mongodb/src/py_cursor.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/py_cursor.rs
estimated_loc: 240
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: db-py-async
    resource: src/rs/vertebra-db/src/py_async.rs
    title: "spawn_rust_db_task_with_attr, block_on_db, and construct_py_arrow_cursor"
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "Extension-specific completion drainer attribute and py.detach GIL release"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Distinct completion drainer and producer-owned ShmCapsule handoff"
tags:
  - rust
  - mongodb
  - pyo3
  - arrow
---

# t09 — Expose sync and async typed and raw PyO3 cursor classes

## Objective & Scope Boundary

Implement the four frozen PyO3 cursor classes in `src/rs/vertebra-mongodb/src/py_cursor.rs` and register them in `src/rs/vertebra-mongodb/src/lib.rs`: `SyncMongoDBCursor`, `AsyncMongoDBCursor`, `SyncMongoDBRawCursor`, and `AsyncMongoDBRawCursor`. Define the unique completion drainer attribute `MONGODB_COMPLETION_DRAINER_ATTR = "_vertebra_mongodb_completion_drainer"` [^adr-004] [^redis-py-client].

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:93-110` — `construct_py_arrow_cursor` returning `vertebra._vertebra.ArrowCursor`.
- `src/rs/vertebra-redis/src/py_client.rs:121-140` — Conditional `freelist` attribute for `Py_GIL_DISABLED`.
- `src/rs/vertebra-mssql/src/lib.rs:635-650` — Calling `construct_py_arrow_cursor` from sync and async PyO3 methods.

## Symbol & Signature Contracts

Define in `src/rs/vertebra-mongodb/src/py_cursor.rs`:

```rust
pub const MONGODB_COMPLETION_DRAINER_ATTR: &str = "_vertebra_mongodb_completion_drainer";
```

All four classes are `#[pyclass(module = "vertebra._mongodb", frozen, immutable_type, weakref)]` (no `freelist` when `Py_GIL_DISABLED`):

- **`SyncMongoDBCursor`**:
  - `#[getter] fn closed(&self) -> bool`
  - `fn fetch_one(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>>`
  - `fn fetch_batch(&self, py: Python<'_>, max_docs: Option<usize> = None) -> PyResult<Py<PyList>>`
  - `fn fetch_all(&self, py: Python<'_>) -> PyResult<Py<PyList>>`
  - `fn to_arrow(&self, py: Python<'_>, schema: Option<Vec<(String, String)>> = None) -> PyResult<Py<PyAny>>` (calls `construct_py_arrow_cursor`) [^db-py-async]
  - `fn close(&self, py: Python<'_>) -> PyResult<()>`
  - `__iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self>` and `__next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>>`
  - `__enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self>` and `__exit__(&self, py: Python<'_>, _exc_type, _exc, _tb) -> PyResult<bool>` (closes cursor, returns `false`).
- **`AsyncMongoDBCursor`**:
  - `#[getter] fn closed(&self) -> bool`
  - `fn fetch_one<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable>`
  - `fn fetch_batch<'py>(&self, py: Python<'py>, max_docs: Option<usize> = None) -> PyResult<TaskAwaitable>`
  - `fn fetch_all<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable>`
  - `fn to_arrow<'py>(&self, py: Python<'py>, schema: Option<Vec<(String, String)>> = None) -> PyResult<TaskAwaitable>`
  - `fn close<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable>`
  - `fn aclose<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable>` (alias for `close`)
  - `__aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self>` and `__anext__<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable>` (raises `StopAsyncIteration` when exhausted).
  - `__aenter__` / `__aexit__` closing cursor asynchronously and returning `false`.
- **`SyncMongoDBRawCursor`**:
  - Same surface as `SyncMongoDBCursor`, except `fetch_one` / `__next__` return `Option<Py<PyBytes>>`, and `fetch_batch` / `fetch_all` return `list[bytes]` (raw BSON document frames).
  - Includes `to_arrow(schema=None)` delegating directly to `MongoCursorHandle::to_shm_arrow`.
- **`AsyncMongoDBRawCursor`**:
  - Async mirror of `SyncMongoDBRawCursor` returning `TaskAwaitable` via `spawn_rust_db_task_with_attr(py, MONGODB_COMPLETION_DRAINER_ATTR, ...)`.
- `pub fn register_py_cursors(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- Every sync blocking call executes `py.detach(|| block_on_db(async move { ... }))` so other Python threads run freely under both GIL and free-threaded `3.14t`/`3.15t` builds.
- `AsyncMongoDBCursor::__anext__` and `AsyncMongoDBRawCursor::__anext__` map `Ok(None)` to `Err(PyStopAsyncIteration::new_err(()))` inside the completion producer.
- `fetch_batch(max_docs=Some(0))` returns `ImproperConfigurationError` instead of looping or hanging.
- `to_arrow` builds the unregistered `ShmRegion` off the GIL inside Tokio, then calls `construct_py_arrow_cursor` when re-attached to Python; if `construct_py_arrow_cursor` fails, the `ShmCapsule` destructor unmaps the region automatically [^adr-004].
- Calling `close()` inside `__exit__` or `__aexit__` never suppresses an active Python exception (returns `false`).

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `src/rs/vertebra-mongodb/src/py_cursor.rs`:

1. `test_drainer_attr_is_unique_mongodb_name` — assert `MONGODB_COMPLETION_DRAINER_ATTR == "_vertebra_mongodb_completion_drainer"`.
2. `test_sync_cursor_closed_and_context_manager` — close `SyncMongoDBCursor` via `__exit__`, assert `closed == true`, assert `fetch_one` raises `InterfaceError`.
3. `test_sync_raw_cursor_rejects_zero_max_docs` — assert `fetch_batch(max_docs=Some(0))` raises `ImproperConfigurationError`.
4. `test_cursor_classes_registered_in_module` — assert all four cursor classes exist on a constructed `PyModule` via `register_py_cursors`.

## Verification

```bash
# Run PyO3 cursor binding unit tests
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb py_cursor::tests --quiet

# Check clippy with warnings denied
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] All four cursor classes export from `vertebra._mongodb` with `frozen` free-threaded attributes.
- [ ] Sync methods release the GIL via `py.detach`; async methods use `_vertebra_mongodb_completion_drainer`.
- [ ] `to_arrow` hands off producer-owned `vertebra.ShmCapsule` `ArrowCursor` objects.
- [ ] All `py_cursor::tests` and `cargo clippy` checks pass.

## Notes & Discoveries

Constructing cursor handles via `pub(crate) fn from_handle(handle: Arc<MongoCursorHandle>, decode_options: DecodeOptions) -> Self` keeps constructors internal to `py_client.rs` (Python callers cannot instantiate detached cursors with invalid state).

[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Async completion bridge and `construct_py_arrow_cursor`.
[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Drainer attribute and `py.detach` pattern.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Distinct drainer attribute and `ShmCapsule` ownership.
