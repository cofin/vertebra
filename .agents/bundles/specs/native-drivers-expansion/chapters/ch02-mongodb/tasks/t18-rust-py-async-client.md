---
type: Task
id: "ch02-mongodb:t18"
chapter_id: ch02-mongodb
title: "Expose AsyncMongoDBClient PyO3 class"
description: "Create src/rs/vertebra-mongodb/src/py_async_client.rs exposing awaitable command, cursor, Arrow, and list methods through the MongoDB completion drainer."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t17"
read_set:
  - "src/rs/vertebra-redis/src/py_client.rs:195-240"
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
files:
  - src/rs/vertebra-mongodb/src/py_async_client.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/py_async_client.rs
estimated_loc: 290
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
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "Async PyO3 client binding with spawn_rust_db_task_with_attr"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-02 and REQ-21 async client surface"
tags:
  - rust
  - mongodb
  - pyo3
  - async
---

# t18 — Expose `AsyncMongoDBClient` PyO3 class

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/py_async_client.rs`, add `pub mod py_async_client;` to `lib.rs`, and register `AsyncMongoDBClient` [^root-spec]. It mirrors `SyncMongoDBClient` (`t17`) with awaitable results [^redis-py-client].

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/py_client.rs:195-240` — Async methods returning `TaskAwaitable` through the drainer attribute.
- `src/rs/vertebra-db/src/py_async.rs:15-24` — `TaskAwaitable` and `spawn_rust_db_task_with_attr` exports.

## Contracts & Edge Cases

- `#[pyclass(module = "vertebra._mongodb", frozen, immutable_type, weakref)] AsyncMongoDBClient` (no `Py` struct prefix) holding `Arc<MongoEngine>`; `#[new]` uses `t16` `build_engine` (workspace `[lints]` already allows `clippy::too_many_arguments`; never add bare allows).
- Same method names and keywords as `t17`; each returns `TaskAwaitable` from `spawn_rust_db_task_with_attr(py, MONGODB_COMPLETION_DRAINER_ATTR, ...)`.
- Cursor-returning methods resolve to `AsyncMongoDBCursor` or `AsyncMongoDBRawCursor`; Arrow methods resolve to `ArrowCursor` via `construct_py_arrow_cursor`.
- Adds `close()` and `aclose()` (both awaitable), `__aenter__`, `__aexit__` (returns `False`), and a redacted `__repr__`.
- Arguments convert to owned BSON before spawning.
- `pub fn register_py_async_client(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
| --- | --- | --- |
| Construction and repr | `mongodb://u:secret@127.0.0.1:1/app` | `closed == false`; `secret` absent from `__repr__` |
| Invalid URI | `http://localhost` | `ImproperConfigurationError` from `__new__` |
| Closed client | Close the engine with `block_on_db(engine.close())`, then await `ping()` in `asyncio.run` via `Python::run` | Raises `InterfaceError` |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib py_async_client:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] `AsyncMongoDBClient` mirrors every `SyncMongoDBClient` method with awaitable results.
- [ ] Async work routes through `_vertebra_mongodb_completion_drainer`.
- [ ] `py_async_client::` tests and `cargo clippy` pass.

[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Async PyO3 client binding pattern.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02 and REQ-21 requirements.
