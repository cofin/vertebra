---
type: Task
id: "ch02-mongodb:t14"
chapter_id: ch02-mongodb
title: "Expose SyncMongoDBCursor and AsyncMongoDBCursor PyO3 classes"
description: "Create src/rs/vertebra-mongodb/src/py_cursor.rs exposing typed sync and async document cursors with Arrow ShmCapsule handoff and the MongoDB completion drainer attribute."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t13"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:93-110"
  - "src/rs/vertebra-redis/src/py_client.rs:121-140"
  - "src/rs/vertebra-mssql/src/lib.rs:635-670"
files:
  - src/rs/vertebra-mongodb/src/py_cursor.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/py_cursor.rs
estimated_loc: 280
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
    title: "spawn_rust_db_task_with_attr, block_on_db, and construct_py_arrow_cursor"
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "Completion drainer attribute and py.detach GIL release"
  - id: mssql-lib
    resource: src/rs/vertebra-mssql/src/lib.rs
    title: "construct_py_arrow_cursor calls from sync PyO3 methods"
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Distinct completion drainer and producer-owned ShmCapsule handoff"
tags:
  - rust
  - mongodb
  - pyo3
  - arrow
---

# t14 — Expose `SyncMongoDBCursor` and `AsyncMongoDBCursor` PyO3 classes

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/py_cursor.rs`, add `pub mod py_cursor;` to `lib.rs`, and register the two typed cursor classes. Define `MONGODB_COMPLETION_DRAINER_ATTR = "_vertebra_mongodb_completion_drainer"` here for every async class [^adr-004] [^redis-py-client]. Raw cursors live in `t15`.

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:93-110` — `construct_py_arrow_cursor` [^db-py-async].
- `src/rs/vertebra-redis/src/py_client.rs:121-140` — Conditional `freelist` for `Py_GIL_DISABLED`.
- `src/rs/vertebra-mssql/src/lib.rs:635-670` — `select_to_arrow` and `stream_arrow_batches` calling `construct_py_arrow_cursor` [^mssql-lib].

## Symbol & Signature Contracts

```rust
pub const MONGODB_COMPLETION_DRAINER_ATTR: &str = "_vertebra_mongodb_completion_drainer";
```

Both classes are `#[pyclass(module = "vertebra._mongodb", frozen, immutable_type, weakref)]` (no `Py` struct prefix) and hold `Arc<MongoCursorHandle>` plus `DecodeOptions`:

- `SyncMongoDBCursor`: `#[getter] closed`, `fetch_one() -> dict | None`, `fetch_batch(max_docs=None) -> list[dict]`, `fetch_all() -> list[dict]`, `to_arrow(schema=None) -> ArrowCursor`, `close()`, `__iter__`, `__next__`, `__enter__`, `__exit__` (closes, returns `False`).
- `AsyncMongoDBCursor`: same methods returning `TaskAwaitable`, plus `aclose()`, `__aiter__`, `__anext__` (raises `StopAsyncIteration` at the end), `__aenter__`, `__aexit__`.
- `pub(crate) fn from_handle(handle: Arc<MongoCursorHandle>, decode_options: DecodeOptions) -> Self` on both, so Python cannot build detached cursors.
- `pub fn register_py_cursors(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- Sync calls run `py.detach(|| block_on_db(async move { ... }))`.
- Async calls use `spawn_rust_db_task_with_attr(py, MONGODB_COMPLETION_DRAINER_ATTR, ...)`.
- `__anext__` maps `Ok(None)` to `PyStopAsyncIteration` inside the completion producer.
- `fetch_batch(max_docs=0)` raises `ImproperConfigurationError`.
- `to_arrow` builds the region off the GIL, then calls `construct_py_arrow_cursor`; on failure the `ShmCapsule` destructor unmaps it [^adr-004].
- `__exit__` and `__aexit__` never suppress exceptions.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `py_cursor.rs`, built on `MongoCursorHandle::new_closed(None)` from `t12`:

1. `test_drainer_attr_is_unique_mongodb_name` — constant equals `"_vertebra_mongodb_completion_drainer"`.
2. `test_sync_cursor_closed_and_context_manager` — `__exit__` leaves `closed == true`; `fetch_one` raises `InterfaceError`.
3. `test_sync_cursor_rejects_zero_max_docs` — `fetch_batch(0)` raises `ImproperConfigurationError`.
4. `test_typed_cursor_classes_registered` — `register_py_cursors` adds both classes to a fresh `PyModule`.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib py_cursor:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] Both typed cursors register as `frozen`, `immutable_type` free-threaded classes.
- [ ] Sync methods release the GIL; async methods use the MongoDB drainer attribute.
- [ ] `to_arrow` hands off a producer-owned `ShmCapsule` `ArrowCursor`.
- [ ] `py_cursor::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Async completion bridge and `construct_py_arrow_cursor`.
[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Drainer attribute and `py.detach` pattern.
[^mssql-lib]: `src/rs/vertebra-mssql/src/lib.rs` — `construct_py_arrow_cursor` call sites.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — Distinct drainer attribute and `ShmCapsule` ownership.
