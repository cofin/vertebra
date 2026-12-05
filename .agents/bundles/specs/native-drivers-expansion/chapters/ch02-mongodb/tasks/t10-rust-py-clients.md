---
type: Task
id: "ch02-mongodb:t10"
chapter_id: ch02-mongodb
title: "Expose SyncMongoDBClient and AsyncMongoDBClient PyO3 classes and module exports"
description: "Create src/rs/vertebra-mongodb/src/py_client.rs exposing SyncMongoDBClient and AsyncMongoDBClient and finalize all vertebra._mongodb module exports."
worksheet_format: full
status: draft
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "ch02-mongodb:t09"
read_set:
  - "src/rs/vertebra-redis/src/py_client.rs:36-86"
  - "src/rs/vertebra-redis/src/lib.rs:63-80"
  - "src/rs/vertebra-db/src/py_async.rs:15-24"
files:
  - src/rs/vertebra-mongodb/src/py_client.rs
  - src/rs/vertebra-mongodb/src/lib.rs
tests:
  - src/rs/vertebra-mongodb/src/py_client.rs
estimated_loc: 250
plan_revision: 2
plan_commit: 1e737c47
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
created_at: "2026-12-05T19:41:06Z"
updated_at: "2026-12-05T19:41:06Z"
sources:
  - id: redis-py-client
    resource: src/rs/vertebra-redis/src/py_client.rs
    title: "PyO3 sync and async client binding pattern"
  - id: root-spec
    resource: .agents/bundles/specs/native-drivers-expansion/spec.md
    title: "REQ-02, REQ-21, REQ-22, REQ-23 native module surface"
tags:
  - rust
  - mongodb
  - pyo3
  - client
---

# t10 — Expose `SyncMongoDBClient` and `AsyncMongoDBClient` PyO3 classes and module exports

## Objective & Scope Boundary

Implement `SyncMongoDBClient` and `AsyncMongoDBClient` in `src/rs/vertebra-mongodb/src/py_client.rs` and finalize `src/rs/vertebra-mongodb/src/lib.rs` registering every constant, BSON type, BSON codec function, client class, and cursor class inside `vertebra._mongodb` [^root-spec]. Do not write `src/py/vertebra/_mongodb.pyi` (`t11`) here.

## Bounded Read Manifest

- `src/rs/vertebra-redis/src/py_client.rs:36-86` — Shared `build_engine_from_args` helper consumed by both sync and async clients.
- `src/rs/vertebra-redis/src/lib.rs:63-80` — Complete `#[pymodule(gil_used = false)]` export registration.
- `src/rs/vertebra-db/src/py_async.rs:15-24` — `TaskAwaitable`, `block_on_db`, and `spawn_rust_db_task_with_attr`.

## Symbol & Signature Contracts

Shared constructor `#[pyo3(signature = (...))]` on both `SyncMongoDBClient` and `AsyncMongoDBClient`:

```text
uri: str
database: str | None = None
app_name: str | None = "vertebra-mongodb"
username: str | None = None
password: str | None = None
auth_source: str | None = None
auth_mechanism: str | None = None
oidc_callback: Callable[[dict[str, Any]], Any] | None = None
server_selection_timeout_ms: int = 5000
connect_timeout_ms: int | None = 10000
socket_timeout_ms: int | None = None
max_pool_size: int | None = None
min_pool_size: int | None = None
max_idle_time_ms: int | None = None
retry_writes: bool | None = None
retry_reads: bool | None = None
direct_connection: bool | None = None
load_balanced: bool | None = None
tls: bool | None = None
tls_ca_file: str | None = None
tls_ca_pem: str | None = None
tls_cert_key_file: str | None = None
tls_allow_invalid_certificates: bool = False
tls_allow_invalid_hostnames: bool = False
use_aws_rds_ca: bool = False
preserve_int_types: bool = False
preserve_binary: bool = False
uuid_representation: str = "standard"
```

Methods on `SyncMongoDBClient` (sync via `py.detach(|| block_on_db(...))`) and `AsyncMongoDBClient` (async returning `TaskAwaitable` via `MONGODB_COMPLETION_DRAINER_ATTR`) follow the Redis client binding layout [^redis-py-client]. Expose these methods:

- `#[getter] fn closed(&self) -> bool`
- `fn ping(&self, database: Option<String> = None) -> bool`
- `fn run_command(&self, command: Mapping[str, Any], database: Option<String> = None) -> dict[str, Any]`
- `fn run_raw_command(&self, command: bytes, database: Option<String> = None) -> bytes`
- `fn run_cursor_command(&self, command: Mapping[str, Any], database: Option<String> = None, batch_size: Option<u32> = None, raw: bool = false) -> Cursor | RawCursor`
- `fn aggregate(&self, collection: Option<String>, pipeline: Sequence[Mapping[str, Any]], database: Option<String> = None, max_time_ms: Option<u64> = None, allow_disk_use: Option<bool> = None, batch_size: Option<u32> = None, raw: bool = false) -> Cursor | RawCursor`
- `fn aggregate_arrow(&self, collection: Option<String>, pipeline: Sequence[Mapping[str, Any]], database: Option<String> = None, schema: Option<Vec<(String, String)>> = None, max_time_ms: Option<u64> = None, allow_disk_use: Option<bool> = None, batch_size: Option<u32> = None) -> ArrowCursor`
- `fn find(&self, collection: String, filter: Option<Mapping[str, Any>> = None, database: Option<String> = None, projection: Option<Mapping[str, Any>> = None, sort: Option<Mapping[str, Any>> = None, limit: Option<i64> = None, skip: Option<u64> = None, max_time_ms: Option<u64> = None, batch_size: Option<u32> = None, raw: bool = false) -> Cursor | RawCursor`
- `fn find_arrow(&self, collection: String, filter: Option<Mapping[str, Any>> = None, database: Option<String> = None, projection: Option<Mapping[str, Any>> = None, schema: Option<Vec<(String, String)>> = None, sort: Option<Mapping[str, Any>> = None, limit: Option<i64> = None, skip: Option<u64> = None, max_time_ms: Option<u64> = None, batch_size: Option<u32> = None) -> ArrowCursor`
- `fn list_databases(&self, filter: Option<Mapping[str, Any>> = None, name_only: Option<bool> = None) -> list[dict[str, Any]]`
- `fn list_collections(&self, database: Option<String> = None, filter: Option<Mapping[str, Any>> = None, name_only: Option<bool> = None, batch_size: Option<u32> = None) -> list[dict[str, Any]]`
- `fn list_collection_names(&self, database: Option<String> = None, filter: Option<Mapping[str, Any>> = None) -> list[str]`
- `fn close(&self)` (plus `fn aclose(&self)` on `AsyncMongoDBClient`)
- `__repr__` showing redacted URI and `closed` flag without passwords or PEM bodies.
- Context managers: `__enter__`/`__exit__` on `SyncMongoDBClient`; `__aenter__`/`__aexit__` on `AsyncMongoDBClient`.

In `src/rs/vertebra-mongodb/src/lib.rs`, populate `__all__` and call `register_bson_types`, `register_bson_codec`, `register_py_cursors`, and `register_py_clients`.

## Edge Cases & Error Semantics

- Non-callable `oidc_callback` fails immediately inside `__new__` with `ImproperConfigurationError`.
- When `use_aws_rds_ca` is `true` and both `tls_ca_file` and `tls_ca_pem` are `None`, resolve `resolve_bundled_aws_rds_ca_pem(py)` inside `__new__` and set `tls = Some(true)`.
- Validate `uuid_representation` inside `__new__` (`"standard"` or `"unspecified"` only).
- `find` with `filter = None` sends an empty BSON document (`bson::Document::new()`).
- Convert all Python mapping/sequence arguments to owned `bson::Document` / `Vec<bson::Document>` while attached to Python, before entering `py.detach` or `spawn_rust_db_task_with_attr`.
- Reject negative `limit`? MongoDB uses negative `limit` for single-batch legacy behavior; pass `i64` directly to `mongodb::Collection::find().limit(...)`.

## Public-Seam Test Blueprint

Inline `#[cfg(test)] mod tests` in `src/rs/vertebra-mongodb/src/py_client.rs`:

1. `test_sync_and_async_client_construction_and_repr_redaction` — construct both clients with embedded password URI, assert `closed == false` and password does not appear in `__repr__`.
2. `test_invalid_uri_and_non_callable_oidc_raise_improper_configuration` — pass `http://localhost` and `oidc_callback=123`, assert `ImproperConfigurationError`.
3. `test_sync_client_close_and_context_manager` — close via `__exit__`, assert `closed == true`, verify `ping()` raises `InterfaceError`.
4. `test_module_exports_all_required_symbols` — initialize `_mongodb` module in Rust test and verify `__version__`, `FREE_THREADED`, `GIL_USED == false`, `AWS_AUTH_COMPILED`, clients, cursors, BSON types, and codec functions.

## Verification

```bash
# Run full vertebra-mongodb Rust unit test suite
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --quiet

# Check clippy and formatting across vertebra-mongodb
cargo fmt --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-mongodb --all-targets -- -D warnings

# Verify zero ring dependency edges
test -z "$(cargo tree --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -i ring 2>/dev/null | grep 'ring v')"
```

## Acceptance Criteria

- [ ] `SyncMongoDBClient` and `AsyncMongoDBClient` expose all required command, aggregate, find, Arrow, and listing methods.
- [ ] All Python arguments convert to owned BSON values before releasing the GIL.
- [ ] `__repr__` omits passwords and CA PEM bodies.
- [ ] Full `cargo test -p vertebra-mongodb`, `cargo fmt --check`, and `cargo clippy` pass cleanly.

## Notes & Discoveries

Explicitly setting `m.add("__all__", ...)` keeps `mypy.stubtest` repeatable against `src/py/vertebra/_mongodb.pyi` in `t11`.

[^redis-py-client]: `src/rs/vertebra-redis/src/py_client.rs` — Sync and async PyO3 client binding pattern.
[^root-spec]: `.agents/bundles/specs/native-drivers-expansion/spec.md` — REQ-02, REQ-21, REQ-22, REQ-23 requirements.
