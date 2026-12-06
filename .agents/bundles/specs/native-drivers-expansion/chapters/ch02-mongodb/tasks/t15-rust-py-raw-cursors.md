---
type: Task
id: "ch02-mongodb:t15"
chapter_id: ch02-mongodb
title: "Expose SyncMongoDBRawCursor and AsyncMongoDBRawCursor PyO3 classes"
description: "Create src/rs/vertebra-mongodb/src/py_raw_cursor.rs exposing sync and async cursors that return raw BSON document bytes and Arrow cursors."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t14"
read_set:
  - "src/rs/vertebra-db/src/py_async.rs:93-110"
files:
  - src/rs/vertebra-mongodb/src/py_raw_cursor.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/py_raw_cursor.rs
estimated_loc: 250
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
  - id: adr-004
    resource: .agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md
    title: "Producer-owned ShmCapsule handoff"
tags:
  - rust
  - mongodb
  - pyo3
  - cursor
---

# t15 — Expose `SyncMongoDBRawCursor` and `AsyncMongoDBRawCursor` PyO3 classes

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/py_raw_cursor.rs`, add `pub mod py_raw_cursor;` to `lib.rs`, and register the two raw cursor classes. They mirror `t14` but return raw BSON frames as `bytes` [^db-py-async].

## Bounded Read Manifest

- `src/rs/vertebra-db/src/py_async.rs:93-110` — `construct_py_arrow_cursor`.

## Contracts & Edge Cases

- Both classes are `#[pyclass(module = "vertebra._mongodb", frozen, immutable_type, weakref)]` (no `Py` struct prefix) holding `Arc<MongoCursorHandle>`.
- `SyncMongoDBRawCursor`: `closed`, `fetch_one() -> bytes | None`, `fetch_batch(max_docs=None) -> list[bytes]`, `fetch_all() -> list[bytes]`, `to_arrow(schema=None)`, `close()`, `__iter__`, `__next__`, `__enter__`, `__exit__`.
- `AsyncMongoDBRawCursor`: async mirror returning `TaskAwaitable` through `spawn_rust_db_task_with_attr(py, MONGODB_COMPLETION_DRAINER_ATTR, ...)`, plus `aclose()`, `__aiter__`, `__anext__`, `__aenter__`, `__aexit__`.
- Reads use `next_raw_doc`, `next_raw_batch`, and `drain_all_raw`; `to_arrow` delegates to `MongoCursorHandle::to_shm_arrow` and `construct_py_arrow_cursor` [^adr-004].
- `pub(crate) fn from_handle(handle: Arc<MongoCursorHandle>) -> Self` on both.
- `pub fn register_py_raw_cursors(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.
- Sync calls run inside `py.detach`; `fetch_batch(0)` raises `ImproperConfigurationError`; `__exit__` returns `False`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Closed raw cursor | `from_handle(Arc::new(MongoCursorHandle::new_closed(None)))`, call `fetch_one` | `InterfaceError` |
| Context manager | `__exit__` | `closed == true`, returns `False` |
| Zero batch | `fetch_batch(0)` | `ImproperConfigurationError` |
| Registration | `register_py_raw_cursors` on a fresh `PyModule` | Both classes present |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib py_raw_cursor:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] Both raw cursors register and return `bytes` frames.
- [ ] Async raw cursors use `MONGODB_COMPLETION_DRAINER_ATTR`.
- [ ] `py_raw_cursor::` tests and `cargo clippy` pass.

[^db-py-async]: `src/rs/vertebra-db/src/py_async.rs` — Async completion bridge and `construct_py_arrow_cursor`.
[^adr-004]: `.agents/bundles/knowledge/decisions/adr-004-optional-driver-wheels-and-shm-ownership.md` — `ShmCapsule` ownership.
