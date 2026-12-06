---
type: Task
id: "ch02-mongodb:t17"
chapter_id: ch02-mongodb
title: "Expose SyncMongoDBClient PyO3 class"
description: "Create src/rs/vertebra-mongodb/src/py_sync_client.rs exposing blocking command, cursor, Arrow, and list methods that release the GIL with py.detach."
worksheet_format: full
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t16"
read_set:
  - "src/rs/vertebra-redis/src/py_client.rs:260-340"
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
files:
  - src/rs/vertebra-mongodb/src/py_sync_client.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/py_sync_client.rs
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
    title: "Sync PyO3 client binding with py.detach and block_on_db"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-02, REQ-21, and REQ-22 native client surface"
tags:
  - rust
  - mongodb
  - pyo3
  - client
---

# t17 — Expose `SyncMongoDBClient` PyO3 class

## Objective & Scope Boundary

Create `src/rs/vertebra-mongodb/src/py_sync_client.rs`, add `pub mod py_sync_client;` to `lib.rs`, and register `SyncMongoDBClient` [^root-spec]. The async client lives in `t18`; `__all__` lives in `t19`.

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/py_client.rs:260-340` — Sync client `new` and `py.detach(|| block_on_db(...))` methods [^redis-py-client].
- `src/rs/vertebra-db/src/py_async.rs:15-24` — `block_on_db` export.

## Symbol & Signature Contracts

`#[pyclass(module = "vertebra._mongodb", frozen, immutable_type, weakref)] SyncMongoDBClient` (no `Py` struct prefix) holding `Arc<MongoEngine>`. `#[new]` takes the `t16` keywords and calls `build_engine` (workspace `[lints]` already allows `clippy::too_many_arguments`; never add bare allows).

- `#[getter] closed -> bool`
- `ping(database=None) -> bool`
- `run_command(command, database=None) -> dict`
- `run_raw_command(command: bytes, database=None) -> bytes`
- `run_cursor_command(command, database=None, batch_size=None, raw=False) -> SyncMongoDBCursor | SyncMongoDBRawCursor`
- `aggregate(collection, pipeline, database=None, max_time_ms=None, allow_disk_use=None, batch_size=None, raw=False) -> SyncMongoDBCursor | SyncMongoDBRawCursor`
- `aggregate_arrow(collection, pipeline, database=None, schema=None, max_time_ms=None, allow_disk_use=None, batch_size=None) -> ArrowCursor`
- `find(collection, filter=None, database=None, projection=None, sort=None, limit=None, skip=None, max_time_ms=None, batch_size=None, raw=False) -> SyncMongoDBCursor | SyncMongoDBRawCursor`
- `find_arrow(collection, filter=None, database=None, projection=None, schema=None, sort=None, limit=None, skip=None, max_time_ms=None, batch_size=None) -> ArrowCursor`
- `list_databases(filter=None, name_only=None) -> list[dict]`
- `list_collections(database=None, filter=None, name_only=None, batch_size=None) -> list[dict]`
- `list_collection_names(database=None, filter=None) -> list[str]`
- `close()`, `__enter__`, `__exit__` (returns `False`), `__repr__` (redacted URI and `closed`, no password or PEM).
- `pub fn register_py_sync_client(m: &Bound<'_, PyModule>) -> PyResult<()>` called from `lib.rs`.

## Edge Cases & Error Semantics

- Every blocking call runs `py.detach(|| block_on_db(async move { ... }))` after converting arguments with `t16` helpers.
- `find(filter=None)` sends an empty document.
- Negative `limit` passes through (MongoDB single-batch semantics).
- Errors convert with `MongoError::to_py_err`.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `py_sync_client.rs`:

1. `test_sync_client_repr_redacts_password` — `mongodb://u:secret@127.0.0.1:1/app`; `closed == false`; `secret` absent from `__repr__`.
2. `test_sync_client_close_and_context_manager` — `__exit__` closes; `ping()` raises `InterfaceError`; second `close()` succeeds.
3. `test_sync_client_rejects_malformed_raw_command` — `run_raw_command(b"\x01\x02")` raises `DataError` without network.

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --lib py_sync_client:: --quiet
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets --quiet -- -D warnings
```

## Acceptance Criteria

- [ ] `SyncMongoDBClient` exposes every listed method and releases the GIL on blocking calls.
- [ ] `__repr__` omits passwords and PEM bodies.
- [ ] `py_sync_client::` tests and `cargo clippy` pass.

## Notes & Discoveries

None.

[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Sync PyO3 client binding pattern.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02, REQ-21, REQ-22 requirements.
