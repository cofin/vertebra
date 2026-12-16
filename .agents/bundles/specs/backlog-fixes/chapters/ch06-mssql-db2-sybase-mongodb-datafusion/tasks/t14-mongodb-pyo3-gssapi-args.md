---
type: Task
id: "ch06:t14"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "MongoDB PyO3 GSSAPI client arguments and constructors (#482)"
description: "Thread gssapi_service_name, gssapi_service_realm, and gssapi_canonicalize_host_name through ClientArgs, SyncMongoDBClient, and AsyncMongoDBClient."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t13"
read_set:
  - "src/rs/vertebra-mongodb/src/py_client_args.rs:1-125"
  - "src/rs/vertebra-mongodb/src/py_sync_client.rs:48-150"
  - "src/rs/vertebra-mongodb/src/py_async_client.rs:48-150"
files:
  - src/rs/vertebra-mongodb/src/py_client_args.rs
  - src/rs/vertebra-mongodb/src/py_sync_client.rs
  - src/rs/vertebra-mongodb/src/py_async_client.rs
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_core.py
estimated_loc: 120
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: mongo-config-rs
    resource: "repo:src/rs/vertebra-mongodb/src/config.rs::MongoClientConfig"
    title: "MongoDB Rust config and authentication mechanism parser"
tags:
  - mongodb
  - gssapi
  - pyo3
  - rust
completed_at: 2026-12-16T19:18:11Z
blocked_reason: null
---

# Task ch06:t14 — MongoDB PyO3 GSSAPI client arguments and constructors (#482)

## Objective & Scope Boundary

Thread `gssapi_service_name`, `gssapi_service_realm`, and `gssapi_canonicalize_host_name` through `ClientArgs` (`py_client_args.rs`) and the PyO3 constructors of `SyncMongoDBClient` (`py_sync_client.rs`) and `AsyncMongoDBClient` (`py_async_client.rs`)[^mongo-config-rs]. Covers the PyO3 FFI portion of GitHub issue `#482`.

## Bounded Read Manifest

- `src/rs/vertebra-mongodb/src/py_client_args.rs:1-125` (`ClientArgs`, `build_engine`)
- `src/rs/vertebra-mongodb/src/py_sync_client.rs:48-150` (`SyncMongoDBClient::new`)
- `src/rs/vertebra-mongodb/src/py_async_client.rs:48-150` (`AsyncMongoDBClient::new`)

## Contracts & Edge Cases

- Add `gssapi_service_name: Option<String>`, `gssapi_service_realm: Option<String>`, and `gssapi_canonicalize_host_name: Option<String>` (defaulting to `None`) to `ClientArgs` in `py_client_args.rs` and assign them onto `MongoClientConfig` inside `build_engine`.
- Expose those keyword-optional parameters on `SyncMongoDBClient::new` (`py_sync_client.rs`) and `AsyncMongoDBClient::new` (`py_async_client.rs`), forwarding them into `ClientArgs`.
- Append the three GSSAPI parameters (`gssapi_service_name`, `gssapi_service_realm`, `gssapi_canonicalize_host_name`) with `= None` defaults after `uuid_representation` to preserve positional and keyword backward compatibility.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/mongodb/test_core.py` with tests verifying `SyncMongoDBClient` and `AsyncMongoDBClient` accept `gssapi_service_name`, `gssapi_service_realm`, and `gssapi_canonicalize_host_name` kwargs, validate invalid canonicalization modes, and surface `NotSupportedError` cleanly when `GSSAPI_AUTH_COMPILED` is `False` (or construct cleanly when `True`).

## Verification

```bash
(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-mongodb --all-targets -- -D warnings) && make dev-ext EXT=mongodb && uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_core.py -q --tb=short
```

## Acceptance Criteria

- `SyncMongoDBClient` and `AsyncMongoDBClient` accept and validate all three GSSAPI properties without breaking positional callers.
- `cargo clippy`, `make dev-ext EXT=mongodb`, and `test_core.py` pass cleanly.

## Notes & Discoveries

- `stubtest` on `vertebra._mongodb` (and therefore full `make lint`) still reports missing `GSSAPI_AUTH_COMPILED` and the three `gssapi_*` constructor parameters on `SyncMongoDBClient.__new__` / `AsyncMongoDBClient.__new__` because `src/py/vertebra/_mongodb.pyi` is owned by `ch06:t15`.
- `GSSAPI_AUTH_COMPILED` is `False` in the default `make dev-ext EXT=mongodb` debug build (without `--features gssapi-auth`), so the compiled-GSSAPI constructor path was not executed at runtime in this run.
- `UV_CACHE_DIR=/tmp/uv-cache` was used in the sandbox environment so `uv run` / `maturin develop` could write cache locks.
