---
type: Task
id: "ch07:t14"
chapter_id: ch07-redis-valkey-cloud-tls-driver-api
title: "Align QueryCancelled transience and forward MongoDB socket_timeout_ms (#539)"
description: "Set QueryCancelled is_transient=false in vertebra-mongodb and vertebra-sybase and forward socket_timeout_ms into MongoDB ClientOptions."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch07:t13"
read_set:
  - "src/rs/vertebra-mongodb/src/config.rs:315-345"
  - "src/rs/vertebra-mongodb/src/error.rs:175-195"
  - "src/rs/vertebra-sybase/src/errors.rs:117-127"
  - "src/rs/vertebra-sybase/src/errors.rs:219-230"
  - "src/py/tests/unit/db/adapters/mongodb/test_config.py:1-120"
  - "src/rs/vertebra-sybase/tests/loopback_wire/query_cancel.rs:235-260"
files:
  - src/rs/vertebra-mongodb/src/config.rs
  - src/rs/vertebra-mongodb/src/error.rs
  - src/rs/vertebra-sybase/src/errors.rs
tests:
  - src/py/tests/unit/db/adapters/mongodb/test_config.py
  - src/rs/vertebra-sybase/tests/loopback_wire/query_cancel.rs
  - src/py/tests/unit/db/driver/test_errors.py
estimated_loc: 110
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 376eb7ec5
sources:
  - id: mongo-config-rs
    resource: repo:src/rs/vertebra-mongodb/src/config.rs::MongoClientConfig.build_client_options
    title: "MongoDB ClientOptions builder"
tags:
  - mongodb
  - sybase
  - errors
completed_at: 2026-12-16T20:58:13Z
blocked_reason: null
---

# Task ch07:t14 — Align QueryCancelled transience and forward MongoDB socket_timeout_ms (#539)

## Objective & Scope Boundary

Align `QueryCancelled` `is_transient = false` across `src/rs/vertebra-mongodb/src/error.rs` and `src/rs/vertebra-sybase/src/errors.rs`, and forward `socket_timeout_ms` to `ClientOptions.socket_timeout` in `src/rs/vertebra-mongodb/src/config.rs`[^mongo-config-rs]. Covers the MongoDB and Sybase portions of GitHub issue `#539`.

## Bounded Read Manifest

- `src/rs/vertebra-mongodb/src/config.rs:315-345` (`build_client_options`)
- `src/rs/vertebra-mongodb/src/error.rs:175-195` (`MongoError::is_transient`)
- `src/rs/vertebra-sybase/src/errors.rs:117-127` and `219-230` (`SybaseError::cancelled`, `classify_by_sqlstate_or_severity`)
- `src/py/tests/unit/db/adapters/mongodb/test_config.py:1-120` and `src/rs/vertebra-sybase/tests/loopback_wire/query_cancel.rs:235-260`

## Contracts & Edge Cases

- In `src/rs/vertebra-mongodb/src/error.rs::MongoError::is_transient`, move `Self::Cancelled { .. }` from the `true` arm into the `false` arm so MongoDB `QueryCancelledError` has `is_transient == false` (matching Db2, Databricks, Oracle, Postgres, and RESP).
- In `src/rs/vertebra-sybase/src/errors.rs`, change `SybaseError::cancelled` (`line 124`) and SQLSTATE `"57014"` (`line 225`) from `true` to `false` so `QueryCancelledError` is non-transient across every driver crate.
- In `src/rs/vertebra-mongodb/src/config.rs::build_client_options`, forward `if let Some(ms) = self.socket_timeout_ms { options.socket_timeout = Some(Duration::from_millis(ms)); }`.

## Test Matrix

- Update/extend Rust unit tests in `vertebra-mongodb`, `vertebra-sybase/tests/loopback_wire/query_cancel.rs`, and Python tests in `mongodb/test_config.py` and `driver/test_errors.py`:
  - Assert `MongoError::Cancelled` and `SybaseError::cancelled` / SQLSTATE `57014` report `is_transient == false`.
  - Assert `MongoClientConfig { socket_timeout_ms: Some(4500), .. }.build_client_options()` populates `options.socket_timeout == Some(Duration::from_millis(4500))`.

## Verification

```bash
make dev-ext EXT=mongodb && make dev-ext EXT=sybase && cargo test --manifest-path src/rs/Cargo.toml -p vertebra-mongodb -p vertebra-sybase && uv run --no-sync pytest src/py/tests/unit/db/adapters/mongodb/test_config.py src/py/tests/unit/db/driver/test_errors.py -q --tb=short
```

## Acceptance Criteria

- Issue `#539` criteria pass: `QueryCancelled` `is_transient` is `false` across all crates and MongoDB `socket_timeout_ms` reaches `ClientOptions`.

## Notes & Discoveries

- **Completed and verified (uncommitted)**:
  - `src/rs/vertebra-mongodb/src/error.rs`: moved `Self::Cancelled { .. }` from the `true` arm into the `false` arm of `MongoError::is_transient`, and updated `test_classify_command_codes` and `test_to_py_err_sets_canonical_type_and_attributes`.
  - `src/rs/vertebra-sybase/src/errors.rs`: updated `SybaseError::cancelled` and SQLSTATE `"57014"` in `classify_by_sqlstate_or_severity` to `is_transient = false`, and updated `cancel_sqlstate_57014_and_cancelled_are_non_transient` (including `sybase_error_to_py`).
  - `src/rs/vertebra-sybase/tests/loopback_wire/query_cancel.rs`: added `assert!(!err.is_transient);` in `attention_cancels_delayed_query_and_allows_next_select_one`.
  - `src/py/tests/unit/db/adapters/mongodb/test_config.py`: added `test_mongodb_config_socket_timeout_forwarding` verifying Python-to-native `socket_timeout_ms` forwarding into `SyncMongoDBClient`.
- **Resolved (`socket_timeout_ms` enforcement in `MongoEngine`)**:
  - Pinned `mongodb = "3.10.2"` exposes no `socket_timeout` or `default_timeout` field on `ClientOptions`, and `ClientOptions::parse` rejects `socketTimeoutMS` URIs.
  - Enforced `socket_timeout_ms` in `src/rs/vertebra-mongodb/src/engine.rs` via `MongoEngine::with_socket_timeout` wrapping driver network operations (`ping`, `run_command`, `run_raw_command`, `run_cursor_command`, `aggregate`, `find`, `list_databases`, `list_collections`, `list_collection_names`) in `tokio::time::timeout`, returning a transient `MongoError::Operational` on expiry, verified by loopback test `test_socket_timeout_ms_bounds_stalled_operations`.
  - Record the `mongodb = "3.10.2"` operation-level `socket_timeout_ms` enforcement note in `ch12-packaging-and-docs` (not edited here per `ch07` Non-Goals).
